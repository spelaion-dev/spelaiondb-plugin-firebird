//! Firebird driver for SpelaionDB, over rsfbclient's pure Rust client: Firebird's wire
//! protocol (versions 10 to 13, which Firebird 3, 4 and 5 speak) with no fbclient library on
//! the user's machine. The client is patched (`vendor/rsfbclient-rust/PATCHED.md`).
//!
//! The client is synchronous, so each connection lives in a thread of its own (an actor) and
//! the rest of the program talks to it through channels, as SpelaionDB's Oracle plugin does.
//!
//! A cancel reaches the statement running there through the patched client's `op_cancel`
//! (`vendor/rsfbclient-rust/PATCHED.md`, 8), written to the socket while the thread waits
//! for the statement's answer, with the contract's `thread_cancel`: it stops what was sent
//! before it, queued or running, and never what is sent after it. [`Pace`] spaces them out, and
//! `exec.rs` says when the server acts on one.
//!
//! What the client cannot do is said, never worked around: TLS (Firebird has none: its wire
//! encryption is used when the server asks for it, and a tunnel is the way to TLS), a client
//! certificate, and logging in as the operating system's user.

mod exec;
mod introspect;
mod types;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use rsfbclient_core::{Dialect, FirebirdClientDbOps, charset};
use rsfbclient_rust::{RustFbClient, RustFbClientAttachmentConfig};
use spelaion_driver_api::thread_cancel::{Canceller, Closer};
use spelaion_driver_api::{
    CancelHandle, Capabilities, ConnectParams, Connection, Driver, DriverError, EventStream,
    ExecEvent, ExecOptions, ObjectInfo, ReferencingKey, Result, SchemaColumn, SchemaInfo,
    SchemaObject, TableInfo, TlsMode, TransactionState,
};
use tokio::sync::{mpsc, oneshot};

pub use introspect::SCHEMA;

/// Settings of a Firebird connection besides host, port, user and database (SpelaionDB
/// checks the keys before a connection opens, ADR-056): `role`, the SQL role to log in with.
pub const OPTIONS: [&str; 1] = ["role"];

/// Firebird's port when the connection names none.
pub const DEFAULT_PORT: u16 = 3050;

/// The Firebird driver. `ConnectParams::database` is the database's path on the server, or
/// an alias of `databases.conf`.
#[derive(Debug, Default, Clone)]
pub struct FirebirdDriver;

#[async_trait]
impl Driver for FirebirdDriver {
    fn engine(&self) -> &str {
        "firebird"
    }

    async fn connect(&self, params: &ConnectParams) -> Result<Box<dyn Connection>> {
        let config = config(params)?;
        let read_only = params.read_only;
        let (ready_tx, ready_rx) = oneshot::channel();
        let (commands, inbox) = mpsc::unbounded_channel();
        let closed = Arc::new(AtomicBool::new(false));
        let thread_closed = closed.clone();
        let waiting = Arc::new(Waiting::default());
        let (thread_waiting, waited) = (waiting.clone(), waiting.clone());
        std::thread::Builder::new()
            .name("firebird connection".into())
            .spawn(move || {
                let mut client = RustFbClient::new(charset::UTF_8);
                let db = match client.attach_database(&config, Dialect::D3, false) {
                    Ok(db) => db,
                    Err(e) => {
                        let _ = ready_tx.send(Err(connect_error(e)));
                        return;
                    }
                };
                // `None` for a server older than protocol 12: it has no `op_cancel`.
                let sender = client.cancel_sender();
                let cancels = match sender {
                    Some(_) => exec::Cancels::Allowed,
                    None => exec::Cancels::Unsupported,
                };
                let pace = Arc::new(Pace::default());
                let paced = Arc::clone(&pace);
                let canceller = Canceller::new(Box::new(move || {
                    let Some(sender) = &sender else { return };
                    // Closed, the thread's read ends sooner or later, and the thread with it. If it
                    // could not be, the server is still asked to stop.
                    if waited.given_up() && sender.close().is_ok() {
                        return;
                    }
                    if paced.due() {
                        // A failed write is a lost connection, which the thread reports.
                        let _ = sender.cancel();
                    }
                }));
                let closer = Closer(Arc::clone(&canceller));
                let mut session = exec::Session {
                    client,
                    db,
                    transaction: exec::Transaction::Idle,
                    read_only,
                    cancels,
                };
                // Between statements the server drops cancels (`exec.rs`).
                session.hold_cancel();
                let _ = ready_tx.send(Ok((
                    Arc::clone(&canceller),
                    cancels != exec::Cancels::Unsupported,
                )));
                actor(
                    &mut session,
                    &canceller,
                    &pace,
                    &thread_waiting,
                    &thread_closed,
                    inbox,
                );
                drop(closer);
                let _ = session.client.detach_database(&mut session.db);
            })
            .map_err(|e| DriverError::Other(format!("could not start the Firebird thread: {e}")))?;
        let (canceller, can_cancel) = ready_rx.await.map_err(|_| {
            DriverError::Connection("the Firebird thread ended while connecting".into())
        })??;
        Ok(Box::new(FirebirdConnection {
            commands,
            closed,
            waiting,
            cancel: Arc::new(FirebirdCancel(canceller)),
            capabilities: Capabilities {
                transactions: true,
                cancel: can_cancel,
                explain: false,
                editable_results: false,
                schemas: false,
                insert_rows: false,
                bound_params: true,
                insert_bytes: false,
            },
        }))
    }
}

/// The client's settings for a connection, from SpelaionDB's parameters: to `connect_addr`
/// when it is given (a tunnel's local end).
fn config(params: &ConnectParams) -> Result<RustFbClientAttachmentConfig> {
    if let Some(key) = params
        .options
        .keys()
        .find(|k| !OPTIONS.contains(&k.as_str()))
    {
        return Err(DriverError::Connection(format!(
            "{key} is not a setting of a Firebird connection"
        )));
    }
    match params.tls {
        TlsMode::Disable | TlsMode::Prefer => {}
        TlsMode::Require | TlsMode::VerifyCa | TlsMode::VerifyFull => {
            return Err(DriverError::Connection(
                "Firebird's protocol has no TLS: set TLS to disable or prefer (its wire encryption is used when the server asks for it), and reach the server through an SSH tunnel for more".into(),
            ));
        }
    }
    if params.client_certificate.is_some() || params.client_key.is_some() {
        return Err(DriverError::Connection(
            "Firebird logs in with a user and a password, not a client certificate".into(),
        ));
    }
    if params.user.is_empty() {
        return Err(DriverError::Connection(
            "a Firebird connection needs a user: logging in as the operating system's user is not supported".into(),
        ));
    }
    if params.database.trim().is_empty() {
        return Err(DriverError::Connection(
            "a Firebird connection needs a database: its path on the server, or an alias".into(),
        ));
    }
    let (host, port) = match params.connect_addr {
        Some(addr) => (addr.ip().to_string(), addr.port()),
        None => (
            params.host.clone(),
            if params.port == 0 {
                DEFAULT_PORT
            } else {
                params.port
            },
        ),
    };
    Ok(RustFbClientAttachmentConfig {
        host,
        port,
        db_name: params.database.clone(),
        user: params.user.clone(),
        pass: params
            .password
            .as_ref()
            .map(|p| p.expose().to_string())
            .unwrap_or_default(),
        role_name: params
            .options
            .get("role")
            .filter(|r| !r.is_empty())
            .cloned(),
        connect_timeout: Some(params.connect_timeout()),
    })
}

/// A failed login, with what the client cannot do said in words (ADR-032).
fn connect_error(e: rsfbclient_core::FbError) -> DriverError {
    let message = e.to_string();
    let lower = message.to_lowercase();
    let reason = if lower.contains("chacha") || lower.contains("wire crypt") {
        Some(
            "the server asks for a wire encryption the client does not have (it has Arc4): add Arc4 to the server's WireCryptPlugin",
        )
    } else if lower.contains("legacy_auth") || lower.contains("authentication") {
        Some(
            "the server refused the login: the client logs in with Srp256 or Srp (the server's AuthServer must list one)",
        )
    } else {
        None
    };
    DriverError::Connection(match reason {
        Some(reason) => format!("{reason} ({message})"),
        None => message,
    })
}

type Reply<T> = oneshot::Sender<Result<T>>;

enum Command {
    Execute {
        /// Its id for cancelling (`thread_cancel`).
        id: u64,
        sql: String,
        params: Vec<String>,
        batch_size: usize,
        events: exec::Events,
    },
    Version(Reply<String>),
    Objects(String, Reply<Vec<ObjectInfo>>),
    Describe(String, String, Reply<TableInfo>),
    Referencing(String, String, Reply<Vec<ReferencingKey>>),
    Columns(String, Reply<Vec<SchemaColumn>>),
    SchemaObjects(String, Reply<Vec<SchemaObject>>),
    TransactionState(Reply<TransactionState>),
}

const VERSION: &str = "SELECT RDB$GET_CONTEXT('SYSTEM', 'ENGINE_VERSION') FROM RDB$DATABASE";

/// The connection thread's loop. Ends when the `FirebirdConnection` is dropped.
fn actor(
    session: &mut exec::Session,
    canceller: &Arc<Canceller>,
    pace: &Pace,
    waiting: &Waiting,
    closed: &AtomicBool,
    mut inbox: mpsc::UnboundedReceiver<Command>,
) {
    while let Some(command) = inbox.blocking_recv() {
        pace.restart();
        match command {
            Command::Execute {
                id,
                sql,
                params,
                batch_size,
                events,
            } => {
                // A cancel that reached it while it was queued means it never starts; one
                // that reaches it while it runs is sent again until it ends ([`Pace`]).
                waiting.lock().events = Some(events.downgrade());
                let work = canceller.begin(id);
                let result = work
                    .check()
                    .and_then(|()| session.execute(&sql, params, batch_size, &events, &work));
                drop(work);
                note_lost(closed, &result);
                if let Err(e) = result {
                    let _ = events.blocking_send(Err(e));
                }
            }
            Command::Version(reply) => {
                let result = session.query(VERSION, Vec::new()).map(|rows| {
                    let version = rows
                        .first()
                        .and_then(|r| r.first())
                        .and_then(|v| match v {
                            rsfbclient_core::SqlType::Text(t) => Some(t.trim().to_string()),
                            _ => None,
                        })
                        .unwrap_or_default();
                    format!("Firebird {version}")
                });
                note_lost(closed, &result);
                let _ = reply.send(result);
            }
            Command::Objects(schema, reply) => {
                let result = introspect::list_objects(session, &schema);
                note_lost(closed, &result);
                let _ = reply.send(result);
            }
            Command::Describe(schema, name, reply) => {
                let result = introspect::describe_table(session, &schema, &name);
                note_lost(closed, &result);
                let _ = reply.send(result);
            }
            Command::Referencing(schema, name, reply) => {
                let result = introspect::list_referencing_keys(session, &schema, &name);
                note_lost(closed, &result);
                let _ = reply.send(result);
            }
            Command::Columns(schema, reply) => {
                let result = introspect::list_columns(session, &schema);
                note_lost(closed, &result);
                let _ = reply.send(result);
            }
            Command::SchemaObjects(schema, reply) => {
                let result = introspect::list_schema_objects(session, &schema);
                note_lost(closed, &result);
                let _ = reply.send(result);
            }
            Command::TransactionState(reply) => {
                let _ = reply.send(Ok(session.transaction.state()));
            }
        }
    }
}

/// A session the client says is gone is marked closed: SpelaionDB then marks it lost
/// (ADR-028).
fn note_lost<T>(closed: &AtomicBool, result: &Result<T>) {
    if let Err(e) = result
        && exec::is_lost(e)
    {
        closed.store(true, Ordering::SeqCst);
    }
}

struct FirebirdConnection {
    commands: mpsc::UnboundedSender<Command>,
    closed: Arc<AtomicBool>,
    waiting: Arc<Waiting>,
    cancel: Arc<FirebirdCancel>,
    capabilities: Capabilities,
}

impl Drop for FirebirdConnection {
    fn drop(&mut self) {
        self.waiting.lock().dropped = true;
    }
}

fn gone() -> DriverError {
    DriverError::Connection("the Firebird connection is closed".into())
}

impl FirebirdConnection {
    async fn ask<T>(&self, make: impl FnOnce(Reply<T>) -> Command) -> Result<T> {
        let (tx, rx) = oneshot::channel();
        self.commands.send(make(tx)).map_err(|_| gone())?;
        rx.await.map_err(|_| gone())?
    }

    fn run(&self, sql: &str, params: Vec<String>, opts: &ExecOptions) -> Result<EventStream> {
        // Bounded: when nobody reads, the Firebird thread waits instead of filling memory.
        let (events, rx) = mpsc::channel::<Result<ExecEvent>>(4);
        self.cancel.0.submit(|id| {
            self.commands
                .send(Command::Execute {
                    id,
                    sql: sql.to_string(),
                    params,
                    batch_size: opts.batch_size.max(1),
                    events,
                })
                .map_err(|_| gone())
        })?;
        Ok(Box::pin(futures_util::stream::unfold(
            rx,
            |mut rx| async move { rx.recv().await.map(|event| (event, rx)) },
        )))
    }
}

#[async_trait]
impl Connection for FirebirdConnection {
    fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    async fn execute(&self, sql: &str, opts: &ExecOptions) -> Result<EventStream> {
        self.run(sql, Vec::new(), opts)
    }

    async fn execute_bound(
        &self,
        sql: &str,
        params: Vec<String>,
        opts: &ExecOptions,
    ) -> Result<EventStream> {
        self.run(sql, params, opts)
    }

    fn cancel_handle(&self) -> Arc<dyn CancelHandle> {
        self.cancel.clone()
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    async fn server_version(&self) -> Result<String> {
        self.ask(Command::Version).await
    }

    async fn transaction_state(&self) -> Result<TransactionState> {
        self.ask(Command::TransactionState).await
    }

    async fn list_schemas(&self) -> Result<Vec<SchemaInfo>> {
        Ok(introspect::list_schemas())
    }

    async fn list_objects(&self, schema: &str) -> Result<Vec<ObjectInfo>> {
        let schema = schema.to_string();
        self.ask(|reply| Command::Objects(schema, reply)).await
    }

    async fn describe_table(&self, schema: &str, name: &str) -> Result<TableInfo> {
        let (schema, name) = (schema.to_string(), name.to_string());
        self.ask(|reply| Command::Describe(schema, name, reply))
            .await
    }

    async fn list_referencing_keys(&self, schema: &str, name: &str) -> Result<Vec<ReferencingKey>> {
        let (schema, name) = (schema.to_string(), name.to_string());
        self.ask(|reply| Command::Referencing(schema, name, reply))
            .await
    }

    async fn list_columns(&self, schema: &str) -> Result<Vec<SchemaColumn>> {
        let schema = schema.to_string();
        self.ask(|reply| Command::Columns(schema, reply)).await
    }

    async fn list_schema_objects(&self, schema: &str) -> Result<Vec<SchemaObject>> {
        let schema = schema.to_string();
        self.ask(|reply| Command::SchemaObjects(schema, reply))
            .await
    }
}

/// How long after each `op_cancel` the next one goes, and then every [`THEN_EVERY`] while the
/// statement runs: the first may reach the server before it starts, and it is dropped.
const CANCEL_AGAIN_AFTER: [Duration; 5] = [
    Duration::from_millis(200),
    Duration::from_millis(400),
    Duration::from_millis(800),
    Duration::from_millis(1600),
    Duration::from_millis(3200),
];
const THEN_EVERY: Duration = Duration::from_secs(5);

/// Spaces out the cancels of one statement. `thread_cancel` asks every 10 ms, which is meant for an
/// engine inside the program: a server that does not stop would get a hundred a second
/// (SpelaionDB's SDB-857).
#[derive(Default)]
struct Pace(Mutex<Sent>);

#[derive(Default)]
struct Sent {
    count: usize,
    /// When the next one may go; none was sent yet without it.
    next: Option<Instant>,
}

impl Pace {
    fn lock(&self) -> MutexGuard<'_, Sent> {
        // A count and a time, valid whatever a panicking holder left.
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Whether a cancel goes now. It is then counted as sent.
    fn due(&self) -> bool {
        let mut sent = self.lock();
        let now = Instant::now();
        if sent.next.is_some_and(|next| now < next) {
            return false;
        }
        let wait = CANCEL_AGAIN_AFTER.get(sent.count).copied();
        sent.next = Some(now + wait.unwrap_or(THEN_EVERY));
        sent.count += 1;
        true
    }

    /// Something else runs: its first cancel goes at once.
    fn restart(&self) {
        *self.lock() = Sent::default();
    }
}

/// The most a cancelled statement's answer is waited for once nobody wants it: if the network lost
/// the connection with no notice, it never comes, and the cancels and the connection would stay
/// until the program ends (SpelaionDB's SDB-873).
const ABANDONED_FOR: Duration = Duration::from_secs(10);

/// Whether anybody still waits for what the connection's thread runs.
#[derive(Default)]
struct Waiting(Mutex<Waited>);

#[derive(Default)]
struct Waited {
    /// The connection was dropped.
    dropped: bool,
    /// Where the last statement's events go.
    events: Option<mpsc::WeakSender<Result<ExecEvent>>>,
    /// Since when a cancel has found nobody waiting.
    since: Option<Instant>,
}

impl Waiting {
    fn lock(&self) -> MutexGuard<'_, Waited> {
        // Valid whatever a panicking holder left.
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Whether nobody has waited for [`ABANDONED_FOR`]. Asked again and again while a cancelled
    /// statement runs.
    fn given_up(&self) -> bool {
        let mut waited = self.lock();
        let read = || {
            let events = waited.events.as_ref().and_then(mpsc::WeakSender::upgrade);
            events.is_some_and(|events| !events.is_closed())
        };
        if !waited.dropped || read() {
            return false;
        }
        waited.since.get_or_insert_with(Instant::now).elapsed() >= ABANDONED_FOR
    }
}

/// Stops the statements submitted before it, queued or running (`thread_cancel`).
struct FirebirdCancel(Arc<Canceller>);

#[async_trait]
impl CancelHandle for FirebirdCancel {
    async fn cancel(&self) -> Result<()> {
        self.0.cancel()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params() -> ConnectParams {
        ConnectParams {
            host: "db.example.com".into(),
            port: 3050,
            user: "SYSDBA".into(),
            database: "/var/lib/firebird/data/app.fdb".into(),
            ..Default::default()
        }
    }

    /// Why `p` is refused. The settings hold the password, so they have no `Debug`.
    fn refusal(p: &ConnectParams) -> String {
        config(p).err().expect("refused").to_string()
    }

    #[test]
    fn a_tunnel_s_local_end_is_where_it_connects() {
        let mut p = params();
        p.connect_addr = Some("127.0.0.1:40123".parse().unwrap());
        let config = config(&p).unwrap();
        assert_eq!((config.host.as_str(), config.port), ("127.0.0.1", 40123));
        assert_eq!(config.db_name, "/var/lib/firebird/data/app.fdb");
    }

    #[test]
    fn tls_client_certificates_and_unknown_options_are_refused() {
        for tls in [TlsMode::Require, TlsMode::VerifyCa, TlsMode::VerifyFull] {
            let mut p = params();
            p.tls = tls;
            assert!(refusal(&p).contains("no TLS"));
        }
        let mut p = params();
        p.client_certificate = Some("cert.pem".into());
        p.client_key = Some("key.pem".into());
        assert!(config(&p).is_err());
        let mut p = params();
        p.options.insert("charset".into(), "WIN1252".into());
        assert!(refusal(&p).contains("charset is not a setting"));
        let mut p = params();
        p.user.clear();
        assert!(config(&p).is_err());
        let mut p = params();
        p.options.insert("role".into(), "READER".into());
        assert_eq!(config(&p).unwrap().role_name.as_deref(), Some("READER"));
    }
}
