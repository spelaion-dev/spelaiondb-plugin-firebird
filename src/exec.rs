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

use rsfbclient_core::{
    Dialect, FbError, FirebirdClientSqlOps, FreeStmtOp, SqlType, StmtType, TrDataAccessMode,
    TrIsolationLevel, TrLockResolution, TrOp, TrRecordVersion, TransactionConfiguration,
};
use rsfbclient_rust::{DbHandle, RustFbClient, TrHandle};
use spelaion_driver_api::{DriverError, ExecEvent, Result, TransactionState};
use tokio::sync::mpsc;

use crate::types::{Batch, schema};

/// How long a statement in a transaction of its own waits for a row another transaction has
/// locked, in seconds. A running statement cannot be cancelled yet, so it never waits forever.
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

/// The attachment and what lives on it: the session's thread owns it.
pub(crate) struct Session {
    pub(crate) client: RustFbClient,
    pub(crate) db: DbHandle,
    pub(crate) transaction: Transaction,
    pub(crate) read_only: bool,
}

/// Where a statement's events go. A send that fails means nobody reads any more: the
/// statement stops there.
pub(crate) type Events = mpsc::Sender<Result<ExecEvent>>;

impl Session {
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
        let config = TransactionConfiguration {
            data_access: TrDataAccessMode::ReadOnly,
            ..self.own_transaction()
        };
        let mut tr = self
            .client
            .begin_transaction(&mut self.db, config)
            .map_err(map_error)?;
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
            drop_statement(&mut self.client, &mut stmt);
            rows
        })()
        .map_err(map_error);
        if !result.as_ref().is_err_and(is_lost) {
            let _ = self.client.transaction_operation(&mut tr, TrOp::Commit);
        }
        result
    }

    /// Runs `sql` with `params` bound in order and sends its events.
    pub(crate) fn execute(
        &mut self,
        sql: &str,
        params: Vec<String>,
        batch_size: usize,
        events: &Events,
    ) -> Result<()> {
        let (tr, own) = match self.transaction {
            Transaction::Open(tr) => (tr, false),
            Transaction::Idle => (self.begin()?, true),
        };
        let result = match self.run(tr, own, sql, params, batch_size, events) {
            // The statement's own transaction is committed before it is said to be done: a
            // change of metadata can still fail there.
            Ok(Ran::Statement(done)) if own => self.end(tr, true).map(|()| done),
            Ok(Ran::Statement(done)) => Ok(done),
            // A `SET TRANSACTION`, `COMMIT` or `ROLLBACK` ended it already.
            Ok(Ran::Control) => Ok(None),
            Err(e) => {
                if own && !is_lost(&e) {
                    let _ = self.end(tr, false);
                }
                Err(e)
            }
        };
        let rows_affected = result?;
        let _ = events.blocking_send(Ok(ExecEvent::Done { rows_affected }));
        Ok(())
    }

    fn run(
        &mut self,
        mut tr: TrHandle,
        own: bool,
        sql: &str,
        params: Vec<String>,
        batch_size: usize,
        events: &Events,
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
            _ => self.statement(tr, kind, &mut stmt, params, batch_size, events),
        };
        drop_statement(&mut self.client, &mut stmt);
        outcome.map(Ran::Statement)
    }

    /// A statement that is neither transaction control nor a `SET TRANSACTION`: its columns
    /// and rows are sent, and its count of rows changed returned. A send that fails means
    /// nobody reads any more: it stops there.
    fn statement(
        &mut self,
        mut tr: TrHandle,
        kind: StmtType,
        stmt: &mut rsfbclient_rust::StmtHandleData,
        params: Vec<String>,
        batch_size: usize,
        events: &Events,
    ) -> Result<Option<u64>> {
        let params: Vec<SqlType> = params.into_iter().map(SqlType::Text).collect();
        if stmt.columns().is_empty() {
            let affected = self
                .client
                .execute(&mut self.db, &mut tr, stmt, params)
                .map_err(map_error)?;
            let dml = matches!(kind, StmtType::Insert | StmtType::Update | StmtType::Delete);
            return Ok(dml.then_some(affected as u64));
        }
        let (schema, readers) = schema(stmt.columns())?;
        let mut batch = Batch::new(schema.clone(), readers);
        if kind == StmtType::ExecProcedure {
            // `EXECUTE PROCEDURE` and a `RETURNING` of one row: their values come back with
            // the execution, as one row.
            let row = self
                .client
                .execute2(&mut self.db, &mut tr, stmt, params)
                .map_err(map_error)?;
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
            .execute(&mut self.db, &mut tr, stmt, params)
            .map_err(map_error)?;
        if events
            .blocking_send(Ok(ExecEvent::Columns(schema)))
            .is_err()
        {
            return Ok(None);
        }
        while let Some(row) = self
            .client
            .fetch(&mut self.db, &mut tr, stmt)
            .map_err(map_error)?
        {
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
/// The word is looked for as a word, outside comments and quotes; the server already said
/// the statement is a commit or a rollback, which has no other place for it.
fn retaining(sql: &str) -> bool {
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
    words.iter().any(|w| w.eq_ignore_ascii_case("retain"))
}

/// Frees a prepared statement. Its answer comes with the next call, as the protocol allows.
fn drop_statement(client: &mut RustFbClient, stmt: &mut rsfbclient_rust::StmtHandleData) {
    let _ = client.free_statement(stmt, FreeStmtOp::Drop);
}

/// The client's error as the contract's: the server's own SQLCODE and message, and a lost
/// connection as a lost connection.
pub(crate) fn map_error(e: FbError) -> DriverError {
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
