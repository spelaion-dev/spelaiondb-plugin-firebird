//! One statement on the connection's thread: its transaction, its columns, its rows in
//! batches, how it ended.
//!
//! The statement is sent as it arrived (SpelaionDB's core split and checked it): this module
//! never changes it and never runs it again. What it is (a query, a `SET TRANSACTION`, a
//! `COMMIT`) is the server's own answer to preparing it, never read from the text.
//!
//! Firebird runs every statement in a transaction. With none open, a statement gets one of its
//! own (`READ COMMITTED`, waiting at most [`LOCK_TIMEOUT`] seconds for a lock), committed when
//! it ends well and rolled back when it fails. `SET TRANSACTION` opens one that lasts until
//! `COMMIT` or `ROLLBACK`; those end it through the protocol's own commit and rollback
//! (`RETAIN` keeps it open).
//!
//! On a read-only connection every transaction is read-only: those the plugin starts are, and
//! one a `SET TRANSACTION` starts is read back from `MON$TRANSACTIONS` and rolled back, with
//! an error, if the server made it writable.
//!
//! A cancel (`op_cancel`, `thread_cancel` in `lib.rs`) reaches a statement only while its own
//! calls run: the server is told to act on cancels when they start ([`Session::allow_cancel`])
//! and to drop them before what follows ([`Session::hold_cancel`]): freeing the statement and
//! ending the transaction the plugin started for it. Firebird stops a rollback that a cancel
//! lands on, leaving its transaction open, and can keep a cancel that arrives as a call ends
//! for the attachment's next call: holding them between statements prevents both.
//!
//! A write that has run in the user's transaction stays there, whatever is cancelled after it:
//! "cancelled" would have the person run it again. So cancels are held as soon as it has run, for
//! the count of its rows and for the rows it returns (SpelaionDB's SDB-873).

use rsfbclient_core::ibase::{fb_cancel_disable, fb_cancel_enable};
use rsfbclient_core::{
    Dialect, FbError, FirebirdClientSqlOps, FreeStmtOp, SqlType, StmtType, TrDataAccessMode,
    TrIsolationLevel, TrLockResolution, TrOp, TrRecordVersion, TransactionConfiguration,
};
use rsfbclient_rust::{DbHandle, RustFbClient, TrHandle};
use spelaion_driver_api::thread_cancel::Work;
use spelaion_driver_api::{DriverError, ExecEvent, Result, TransactionState};
use tokio::sync::mpsc;

use crate::types::{Batch, schema};

/// How long a statement in a transaction of its own waits for a row another transaction has
/// locked, in seconds. A cancel also stops the wait.
pub(crate) const LOCK_TIMEOUT: u32 = 30;

/// Whether the transaction a `SET TRANSACTION` started is read-only, as the server says.
const READ_ONLY_NOW: &str =
    "SELECT MON$READ_ONLY FROM MON$TRANSACTIONS WHERE MON$TRANSACTION_ID = CURRENT_TRANSACTION";

/// The session's transaction between statements.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Transaction {
    /// None open: the next statement runs in a transaction of its own.
    Idle,
    /// One a `SET TRANSACTION` started, until `COMMIT` or `ROLLBACK`.
    Open(TrHandle),
}

impl Transaction {
    pub(crate) fn state(self) -> TransactionState {
        match self {
            Transaction::Idle => TransactionState::Idle,
            Transaction::Open(_) => TransactionState::Open,
        }
    }
}

/// Whether the server acts on a cancel that reaches the attachment now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Cancels {
    /// The server speaks a protocol older than 12, which has no `op_cancel`.
    Unsupported,
    /// It acts on them: one of the plugin's calls for a statement or a query runs.
    Allowed,
    /// It drops them (`fb_cancel_disable`), and forgot any it kept.
    Held,
}

/// The attachment and what lives on it: the session's thread owns it.
pub(crate) struct Session {
    pub(crate) client: RustFbClient,
    pub(crate) db: DbHandle,
    pub(crate) transaction: Transaction,
    pub(crate) read_only: bool,
    pub(crate) cancels: Cancels,
}

/// Where a statement's events go. A send that fails means nobody reads any more: the
/// statement stops there.
pub(crate) type Events = mpsc::Sender<Result<ExecEvent>>;

impl Session {
    /// Has the server act on cancels: the calls of a statement or a query follow.
    pub(crate) fn allow_cancel(&mut self) {
        match self.cancels {
            Cancels::Held => {
                // A failed write is a lost connection, which the next call reports.
                let _ = self.client.cancel_operation(fb_cancel_enable);
                self.cancels = Cancels::Allowed;
            }
            Cancels::Allowed | Cancels::Unsupported => {}
        }
    }

    /// Has the server drop cancels, and forget one it kept: what follows (freeing a
    /// statement, ending a transaction) must not stop half-way, and the next statement must
    /// not meet a cancel meant for this one.
    pub(crate) fn hold_cancel(&mut self) {
        match self.cancels {
            Cancels::Allowed => {
                let _ = self.client.cancel_operation(fb_cancel_disable);
                self.cancels = Cancels::Held;
            }
            Cancels::Held | Cancels::Unsupported => {}
        }
    }

    /// The settings of a transaction the plugin starts.
    fn own_transaction(&self) -> TransactionConfiguration {
        TransactionConfiguration {
            data_access: if self.read_only {
                TrDataAccessMode::ReadOnly
            } else {
                TrDataAccessMode::ReadWrite
            },
            isolation: TrIsolationLevel::ReadCommited(TrRecordVersion::RecordVersion),
            lock_resolution: TrLockResolution::Wait(Some(LOCK_TIMEOUT)),
        }
    }

    fn begin(&mut self) -> Result<TrHandle> {
        let config = self.own_transaction();
        self.client
            .begin_transaction(&mut self.db, config)
            .map_err(map_error)
    }

    /// Ends a transaction the plugin started for one statement.
    fn end(&mut self, mut tr: TrHandle, commit: bool) -> Result<()> {
        let op = if commit { TrOp::Commit } else { TrOp::Rollback };
        self.client
            .transaction_operation(&mut tr, op)
            .map_err(map_error)
    }

    /// The rows of a query the plugin wrote (the explorer's, the server's version), with
    /// `params` bound in order, in a read-only transaction of its own: never the user's.
    pub(crate) fn query(&mut self, sql: &str, params: Vec<String>) -> Result<Vec<Vec<SqlType>>> {
        self.allow_cancel();
        let config = TransactionConfiguration {
            data_access: TrDataAccessMode::ReadOnly,
            ..self.own_transaction()
        };
        let begun = self
            .client
            .begin_transaction(&mut self.db, config)
            .map_err(map_error);
        let mut tr = match begun {
            Ok(tr) => tr,
            Err(e) => {
                self.hold_cancel();
                return Err(e);
            }
        };
        let result = (|| {
            let (_, mut stmt) =
                self.client
                    .prepare_statement(&mut self.db, &mut tr, Dialect::D3, sql)?;
            let params: Vec<SqlType> = params.into_iter().map(SqlType::Text).collect();
            let rows = self
                .client
                .execute(&mut self.db, &mut tr, &mut stmt, params)
                .and_then(|_| {
                    let mut rows = Vec::new();
                    while let Some(row) = self.client.fetch(&mut self.db, &mut tr, &mut stmt)? {
                        rows.push(row.into_iter().map(|c| c.value).collect());
                    }
                    Ok(rows)
                });
            self.hold_cancel();
            drop_statement(&mut self.client, &mut stmt);
            rows
        })()
        .map_err(map_error);
        self.hold_cancel();
        if !result.as_ref().is_err_and(is_lost) {
            let _ = self.client.transaction_operation(&mut tr, TrOp::Commit);
        }
        result
    }

    /// Runs `sql` with `params` bound in order and sends its events. `work` is the
    /// statement's place in `thread_cancel`: a cancel that reached it is checked between the
    /// calls where the server would not see it.
    pub(crate) fn execute(
        &mut self,
        sql: &str,
        params: Vec<String>,
        batch_size: usize,
        events: &Events,
        work: &Work,
    ) -> Result<()> {
        self.allow_cancel();
        let ran = match self.transaction {
            Transaction::Open(tr) => self
                .run(tr, false, sql, params, batch_size, events, work)
                .map(|ran| (tr, false, ran)),
            Transaction::Idle => self.begin().and_then(|tr| {
                match self.run(tr, true, sql, params, batch_size, events, work) {
                    Ok(ran) => Ok((tr, true, ran)),
                    Err(e) => {
                        self.hold_cancel();
                        if !is_lost(&e) {
                            let _ = self.end(tr, false);
                        }
                        Err(e)
                    }
                }
            }),
        };
        // The statement's own calls are over: what follows is not stopped half-way.
        self.hold_cancel();
        let rows_affected = match ran? {
            // The statement's own transaction is committed before it is said to be done: a
            // change of metadata can still fail there, and the transaction is then rolled
            // back.
            (tr, true, Ran::Statement(done)) => match self.end(tr, true) {
                Ok(()) => done,
                Err(e) => {
                    if !is_lost(&e) {
                        let _ = self.end(tr, false);
                    }
                    return Err(e);
                }
            },
            (_, false, Ran::Statement(done)) => done,
            // A `SET TRANSACTION`, `COMMIT` or `ROLLBACK` ended it already.
            (_, _, Ran::Control) => None,
        };
        let _ = events.blocking_send(Ok(ExecEvent::Done { rows_affected }));
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn run(
        &mut self,
        mut tr: TrHandle,
        own: bool,
        sql: &str,
        params: Vec<String>,
        batch_size: usize,
        events: &Events,
        work: &Work,
    ) -> Result<Ran> {
        let (kind, mut stmt) = self
            .client
            .prepare_statement(&mut self.db, &mut tr, Dialect::D3, sql)
            .map_err(map_error)?;
        let outcome = match kind {
            StmtType::StartTrans => {
                drop_statement(&mut self.client, &mut stmt);
                return self.start(tr, own, sql).map(|()| Ran::Control);
            }
            StmtType::Commit | StmtType::Rollback => {
                drop_statement(&mut self.client, &mut stmt);
                return self.finish(tr, own, kind, sql).map(|()| Ran::Control);
            }
            _ => self.statement(
                tr, own, kind, sql, &mut stmt, params, batch_size, events, work,
            ),
        };
        self.hold_cancel();
        drop_statement(&mut self.client, &mut stmt);
        outcome.map(Ran::Statement)
    }

    /// A statement that is neither transaction control nor a `SET TRANSACTION`: its columns
    /// and rows are sent, and its count of rows changed returned. A send that fails means
    /// nobody reads any more: it stops there. So does a cancel that reached it while it
    /// waited for a reader, before its next fetch.
    #[allow(clippy::too_many_arguments)]
    fn statement(
        &mut self,
        mut tr: TrHandle,
        own: bool,
        kind: StmtType,
        sql: &str,
        stmt: &mut rsfbclient_rust::StmtHandleData,
        params: Vec<String>,
        batch_size: usize,
        events: &Events,
        work: &Work,
    ) -> Result<Option<u64>> {
        work.check()?;
        let params: Vec<SqlType> = params.into_iter().map(SqlType::Text).collect();
        if stmt.columns().is_empty() {
            self.client
                .execute_only(&mut tr, stmt, params)
                .map_err(map_error)?;
            let changed = self.changed(stmt)?;
            let dml = matches!(kind, StmtType::Insert | StmtType::Update | StmtType::Delete);
            return Ok(changed.filter(|_| dml));
        }
        let (schema, readers) = schema(stmt.columns())?;
        let mut batch = Batch::new(schema.clone(), readers);
        if kind == StmtType::ExecProcedure {
            // `EXECUTE PROCEDURE` and a `RETURNING` of one row: their values come back with
            // the execution, as one row.
            let row = self
                .client
                .execute2_then_hold(&mut tr, stmt, params)
                .map_err(map_error)?;
            if self.cancels == Cancels::Allowed {
                self.cancels = Cancels::Held;
            }
            if events
                .blocking_send(Ok(ExecEvent::Columns(schema)))
                .is_err()
            {
                return Ok(None);
            }
            batch.push(row)?;
            let _ = events.blocking_send(Ok(ExecEvent::Batch(batch.take()?)));
            return Ok(None);
        }
        self.client
            .execute_only(&mut tr, stmt, params)
            .map_err(map_error)?;
        // A `RETURNING` of several rows has changed them all by now. In a transaction of its own
        // a cancel still undoes it. An `EXECUTE BLOCK` or a procedure that has changed some goes on
        // working between its rows, so it can always be cancelled, whatever the server counts by now.
        let stays = !own && changes_rows(sql) && self.changed(stmt)?.is_some_and(|rows| rows > 0);
        if !stays {
            self.allow_cancel();
        }
        let check = || if stays { Ok(()) } else { work.check() };
        if events
            .blocking_send(Ok(ExecEvent::Columns(schema)))
            .is_err()
        {
            return Ok(None);
        }
        while let Some(row) = check().and_then(|()| {
            self.client
                .fetch(&mut self.db, &mut tr, stmt)
                .map_err(map_error)
        })? {
            batch.push(row)?;
            if batch.rows() >= batch_size
                && events
                    .blocking_send(Ok(ExecEvent::Batch(batch.take()?)))
                    .is_err()
            {
                return Ok(None);
            }
        }
        if batch.rows() > 0 {
            let _ = events.blocking_send(Ok(ExecEvent::Batch(batch.take()?)));
        }
        Ok(None)
    }

    /// How many rows the statement that has just run changed, with cancels held from here on.
    /// `None` when the server does not say: it has run all the same.
    fn changed(&mut self, stmt: &rsfbclient_rust::StmtHandleData) -> Result<Option<u64>> {
        self.hold_cancel();
        match self.client.affected_rows(stmt).map_err(map_error) {
            Ok(rows) => Ok(Some(rows as u64)),
            Err(e) if is_lost(&e) => Err(e),
            Err(_) => Ok(None),
        }
    }

    /// `SET TRANSACTION`: starts the transaction it describes, which lasts until `COMMIT` or
    /// `ROLLBACK`.
    fn start(&mut self, tr: TrHandle, own: bool, sql: &str) -> Result<()> {
        if !own {
            return Err(DriverError::Database {
                code: None,
                message: "a transaction is open already: COMMIT or ROLLBACK it first".into(),
                detail: None,
                hint: None,
                position: None,
            });
        }
        // The transaction prepared it only: nothing ran in it.
        self.end(tr, false)?;
        let mut started = self
            .client
            .start_transaction_sql(Dialect::D3, sql)
            .map_err(map_error)?;
        if self.read_only {
            match self.is_read_only(started) {
                Ok(true) => {}
                Ok(false) => {
                    self.hold_cancel();
                    let _ = self
                        .client
                        .transaction_operation(&mut started, TrOp::Rollback);
                    return Err(DriverError::Database {
                        code: None,
                        message: "this connection is read-only: its transactions are read-only (SET TRANSACTION READ ONLY)".into(),
                        detail: None,
                        hint: None,
                        position: None,
                    });
                }
                Err(e) => {
                    self.hold_cancel();
                    let _ = self
                        .client
                        .transaction_operation(&mut started, TrOp::Rollback);
                    return Err(e);
                }
            }
        }
        self.transaction = Transaction::Open(started);
        Ok(())
    }

    /// Whether the server made `tr` read-only.
    fn is_read_only(&mut self, mut tr: TrHandle) -> Result<bool> {
        let (_, mut stmt) = self
            .client
            .prepare_statement(&mut self.db, &mut tr, Dialect::D3, READ_ONLY_NOW)
            .map_err(map_error)?;
        let result = self
            .client
            .execute(&mut self.db, &mut tr, &mut stmt, Vec::new())
            .and_then(|_| self.client.fetch(&mut self.db, &mut tr, &mut stmt));
        drop_statement(&mut self.client, &mut stmt);
        let row = result.map_err(map_error)?;
        Ok(matches!(
            row.as_deref().and_then(|r| r.first()).map(|c| &c.value),
            Some(SqlType::Integer(1))
        ))
    }

    /// `COMMIT` and `ROLLBACK`, `RETAIN` or not: through the protocol's own commit and
    /// rollback, on the transaction a `SET TRANSACTION` opened. With none open there is
    /// nothing to end.
    fn finish(&mut self, tr: TrHandle, own: bool, kind: StmtType, sql: &str) -> Result<()> {
        if own {
            self.end(tr, false)?;
        } else {
            let retaining = retaining(sql);
            let op = match (kind, retaining) {
                (StmtType::Commit, false) => TrOp::Commit,
                (StmtType::Commit, true) => TrOp::CommitRetaining,
                (_, false) => TrOp::Rollback,
                (_, true) => TrOp::RollbackRetaining,
            };
            let mut open = tr;
            self.client
                .transaction_operation(&mut open, op)
                .map_err(map_error)?;
            if !retaining {
                self.transaction = Transaction::Idle;
            }
        }
        Ok(())
    }
}

/// What a statement was, for the transaction the plugin may have started for it.
enum Ran {
    /// It ran in it, changing that many rows when it says: commit it.
    Statement(Option<u64>),
    /// It was transaction control, which ended it already.
    Control,
}

/// Whether a `COMMIT` or `ROLLBACK` the server prepared keeps its transaction (`RETAIN`,
/// `RETAIN SNAPSHOT`).
/// The server already said the statement is a commit or a rollback, which has no other place for
/// the word.
fn retaining(sql: &str) -> bool {
    words(sql).iter().any(|w| w.eq_ignore_ascii_case("retain"))
}

/// Whether `sql` is an `INSERT`, `UPDATE`, `DELETE` or `MERGE`. The server calls one that returns
/// several rows a select, as it does an `EXECUTE BLOCK` that returns them, so its first word says.
fn changes_rows(sql: &str) -> bool {
    words(sql).first().is_some_and(|first| {
        ["insert", "update", "delete", "merge"]
            .iter()
            .any(|w| first.eq_ignore_ascii_case(w))
    })
}

/// The words of `sql` outside comments and quotes.
fn words(sql: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut word = String::new();
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '-' if chars.peek() == Some(&'-') => {
                for c in chars.by_ref() {
                    if c == '\n' {
                        break;
                    }
                }
            }
            '/' if chars.peek() == Some(&'*') => {
                chars.next();
                let mut star = false;
                for c in chars.by_ref() {
                    if star && c == '/' {
                        break;
                    }
                    star = c == '*';
                }
            }
            '\'' | '"' => {
                for d in chars.by_ref() {
                    if d == c {
                        break;
                    }
                }
            }
            c if c.is_alphanumeric() || c == '_' || c == '$' => {
                word.push(c);
                continue;
            }
            _ => {}
        }
        if !word.is_empty() {
            words.push(std::mem::take(&mut word));
        }
    }
    if !word.is_empty() {
        words.push(word);
    }
    words
}

/// Frees a prepared statement. Its answer comes with the next call, as the protocol allows.
fn drop_statement(client: &mut RustFbClient, stmt: &mut rsfbclient_rust::StmtHandleData) {
    let _ = client.free_statement(stmt, FreeStmtOp::Drop);
}

/// The client's error as the contract's: the server's own SQLCODE and message, a call a
/// cancel stopped as cancelled, and a lost connection as a lost connection.
pub(crate) fn map_error(e: FbError) -> DriverError {
    if rsfbclient_rust::is_cancelled(&e) {
        return DriverError::Cancelled;
    }
    if rsfbclient_rust::is_shut_down(&e) {
        return DriverError::Connection(match e {
            FbError::Sql { msg, .. } => {
                format!("Firebird ended the connection: {}", msg.trim_end())
            }
            other => other.to_string(),
        });
    }
    match e {
        FbError::Sql { msg, code } => DriverError::Database {
            code: Some(code.to_string()),
            message: msg.trim_end().to_string(),
            detail: None,
            hint: None,
            position: None,
        },
        FbError::Io(e) => {
            DriverError::Connection(format!("the connection to Firebird failed: {e}"))
        }
        FbError::Other(message) => DriverError::Other(message),
    }
}

/// Whether an error means the session is gone: SpelaionDB then marks it lost (ADR-028) and
/// never runs anything on it again.
pub(crate) fn is_lost(e: &DriverError) -> bool {
    matches!(e, DriverError::Connection(_))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_write_is_told_by_its_first_word() {
        for sql in [
            "INSERT INTO t SELECT 1 FROM u RETURNING id",
            " -- a note\n update t SET a = 1 RETURNING a",
            "/* execute block */DELETE FROM t RETURNING a",
            "merge INTO t USING u ON t.a = u.a WHEN MATCHED THEN DELETE RETURNING t.a",
        ] {
            assert!(changes_rows(sql), "{sql}");
        }
        for sql in [
            "/* insert */ EXECUTE BLOCK RETURNS (n INT) AS BEGIN INSERT INTO t VALUES (1); END",
            "SELECT * FROM writes_and_returns",
            "WITH \"update\" AS (SELECT 1 a FROM t) SELECT a FROM \"update\"",
            "",
        ] {
            assert!(!changes_rows(sql), "{sql}");
        }
    }

    #[test]
    fn retain_is_read_as_a_word_outside_comments_and_quotes() {
        assert!(retaining("COMMIT RETAIN"));
        assert!(retaining("commit work retain snapshot;"));
        assert!(retaining("ROLLBACK /* keep it */ RETAIN"));
        assert!(!retaining("COMMIT"));
        assert!(!retaining("COMMIT -- retain\n"));
        assert!(!retaining("COMMIT /* retain */"));
        assert!(!retaining("ROLLBACK WORK"));
        assert!(!retaining("COMMIT_RETAIN"));
    }
}
