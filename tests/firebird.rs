//! The driver against a real Firebird 5 (`ci/services.sh`): the type zoo, transactions, a
//! read-only connection, statements that return rows in other ways, bound values, the
//! explorer and cancelling. **A new type is added to the zoo first.**
//!
//! It needs `SPELAION_TEST_FIREBIRD` (`127.0.0.1:13050`, wire encryption on). Without it the
//! tests are skipped, which does not count as tested. Logging in and cancelling are tried with
//! wire encryption off too, on `SPELAION_TEST_FIREBIRD_PLAIN` (`127.0.0.1:13051`).

use std::time::{Duration, Instant};

use futures_util::StreamExt;
use spelaion_driver_api::{
    ConnectParams, Connection, Driver, DriverError, ExecEvent, ExecOptions, LogicalType,
    ObjectKind, ResultSchema, SchemaObjectKind, Secret, TransactionState, Value,
};
use spelaion_driver_firebird::{FirebirdDriver, SCHEMA};

const DATABASE: &str = "/var/lib/firebird/data/spelaion.fdb";

fn server() -> Option<(String, u16)> {
    let Ok(addr) = std::env::var("SPELAION_TEST_FIREBIRD") else {
        eprintln!("SPELAION_TEST_FIREBIRD not set: test skipped");
        return None;
    };
    let (host, port) = addr.rsplit_once(':').expect("host:port");
    Some((host.to_string(), port.parse().expect("a port")))
}

/// The servers logging in and cancelling are tried on: wire encryption on (Arc4) and off.
/// The first is required as `server()` is; the second only when its variable is set.
fn every_server() -> Vec<(&'static str, (String, u16))> {
    let mut servers = Vec::new();
    for (label, var) in [
        ("Arc4", "SPELAION_TEST_FIREBIRD"),
        ("plain", "SPELAION_TEST_FIREBIRD_PLAIN"),
    ] {
        match std::env::var(var) {
            Ok(addr) => {
                let (host, port) = addr.rsplit_once(':').expect("host:port");
                servers.push((label, (host.to_string(), port.parse().expect("a port"))));
            }
            Err(_) => eprintln!("{var} not set: the {label} server is skipped"),
        }
    }
    servers
}

async fn connect((host, port): &(String, u16), read_only: bool) -> Box<dyn Connection> {
    let params = ConnectParams {
        host: host.clone(),
        port: *port,
        user: "spelaion".into(),
        password: Some(Secret::new("spelaion")),
        database: DATABASE.into(),
        read_only,
        ..Default::default()
    };
    FirebirdDriver.connect(&params).await.expect("connects")
}

/// Firebird refuses two changes of metadata at once from two transactions ("update conflicts
/// with concurrent update"): the tests take turns.
static TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// A name of this test run's own, so runs and tests never meet.
fn unique(name: &str) -> String {
    format!("{name}_{}", std::process::id())
}

/// What one statement gave: its columns, its rows and its count of rows changed.
struct Outcome {
    schema: Option<ResultSchema>,
    rows: Vec<Vec<Value>>,
    affected: Option<u64>,
}

async fn try_run(c: &dyn Connection, sql: &str, params: &[&str]) -> Result<Outcome, DriverError> {
    let opts = ExecOptions {
        batch_size: 2,
        ..Default::default()
    };
    let mut events = if params.is_empty() {
        c.execute(sql, &opts).await?
    } else {
        c.execute_bound(sql, params.iter().map(|p| p.to_string()).collect(), &opts)
            .await?
    };
    let mut outcome = Outcome {
        schema: None,
        rows: Vec::new(),
        affected: None,
    };
    let mut done = false;
    while let Some(event) = events.next().await {
        match event? {
            ExecEvent::Columns(schema) => outcome.schema = Some((*schema).clone()),
            ExecEvent::Batch(batch) => {
                let schema = outcome.schema.as_ref().expect("columns before rows");
                for row in 0..batch.num_rows() {
                    outcome.rows.push(
                        (0..batch.num_columns())
                            .map(|i| {
                                Value::from_array(
                                    batch.column(i).as_ref(),
                                    row,
                                    schema.columns[i].logical,
                                )
                                .expect("a value")
                            })
                            .collect(),
                    );
                }
            }
            ExecEvent::Done { rows_affected } => {
                outcome.affected = rows_affected;
                done = true;
            }
            other => panic!("{sql}: unexpected {other:?}"),
        }
    }
    assert!(done, "{sql}: no Done");
    Ok(outcome)
}

async fn run(c: &dyn Connection, sql: &str) -> Outcome {
    try_run(c, sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

async fn refused(c: &dyn Connection, sql: &str) -> String {
    match try_run(c, sql, &[]).await {
        Ok(_) => panic!("{sql}: ran"),
        Err(e) => e.to_string(),
    }
}

async fn count(c: &dyn Connection, table: &str) -> String {
    text(&run(c, &format!("SELECT COUNT(*) FROM {table}")).await.rows[0][0])
}

fn text(v: &Value) -> String {
    match v {
        Value::Null => "NULL".into(),
        other => other.to_string(),
    }
}

/// Every type, read back exactly: its logical type, how Firebird names it, and its value.
#[tokio::test]
async fn the_type_zoo_comes_back_exactly() {
    let _turn = TURN.lock().await;
    let Some(server) = server() else { return };
    let c = connect(&server, false).await;
    let table = unique("ZOO");
    run(
        c.as_ref(),
        &format!(
            "RECREATE TABLE {table} (\
             S SMALLINT, I INTEGER, B BIGINT, H INT128, \
             N18 NUMERIC(18,2), N4 NUMERIC(4,1), D9 DECIMAL(9,3), N38 NUMERIC(38,4), \
             F FLOAT, DP DOUBLE PRECISION, DF16 DECFLOAT(16), DF34 DECFLOAT(34), \
             DT DATE, TM TIME, TS TIMESTAMP, \
             TMZ TIME WITH TIME ZONE, TSZ TIMESTAMP WITH TIME ZONE, BO BOOLEAN, \
             C CHAR(5), V VARCHAR(20), O CHAR(4) CHARACTER SET OCTETS, \
             BT BLOB SUB_TYPE TEXT, BB BLOB SUB_TYPE BINARY, BU BLOB SUB_TYPE -1)"
        ),
    )
    .await;
    let inserted = run(
        c.as_ref(),
        &format!(
            "INSERT INTO {table} VALUES (\
             -32768, 2147483647, 9223372036854775807, -170141183460469231731687303715884105728, \
             1234567890123456.78, -999.9, 123456.789, 1234567890123456789012345678901234.5678, \
             1.5, 0.1, 1234567890123456, -1.234567890123456789012345678901234E-6143, \
             DATE '0001-01-01', TIME '23:59:59.9999', TIMESTAMP '2024-02-29 12:34:56.7891', \
             TIME '10:00:00 Europe/Madrid', TIMESTAMP '2024-07-01 10:00:00.1234 America/Argentina/ComodRivadavia', TRUE, \
             'ab', 'ñandú 漢字 🙂', x'00FF10A0', \
             'a long text', x'DEADBEEF', x'0102')"
        ),
    )
    .await;
    assert_eq!(inserted.affected, Some(1));
    run(
        c.as_ref(),
        &format!("INSERT INTO {table} (S) VALUES (NULL)"),
    )
    .await;

    let read = run(
        c.as_ref(),
        &format!("SELECT * FROM {table} ORDER BY S NULLS LAST"),
    )
    .await;
    let schema = read.schema.expect("columns");
    let expected: [(&str, LogicalType, &str, &str); 24] = [
        ("S", LogicalType::Int, "SMALLINT", "-32768"),
        ("I", LogicalType::Int, "INTEGER", "2147483647"),
        ("B", LogicalType::Int, "BIGINT", "9223372036854775807"),
        (
            "H",
            LogicalType::Decimal,
            "INT128",
            "-170141183460469231731687303715884105728",
        ),
        (
            "N18",
            LogicalType::Decimal,
            "NUMERIC(18,2)",
            "1234567890123456.78",
        ),
        ("N4", LogicalType::Decimal, "NUMERIC(4,1)", "-999.9"),
        ("D9", LogicalType::Decimal, "DECIMAL(9,3)", "123456.789"),
        (
            "N38",
            LogicalType::Decimal,
            "NUMERIC(38,4)",
            "1234567890123456789012345678901234.5678",
        ),
        ("F", LogicalType::Float, "FLOAT", "1.5"),
        ("DP", LogicalType::Float, "DOUBLE PRECISION", "0.1"),
        (
            "DF16",
            LogicalType::Native,
            "DECFLOAT(16)",
            "1234567890123456",
        ),
        (
            "DF34",
            LogicalType::Native,
            "DECFLOAT(34)",
            "-1.234567890123456789012345678901234E-6143",
        ),
        ("DT", LogicalType::Date, "DATE", "0001-01-01"),
        ("TM", LogicalType::Time, "TIME", "23:59:59.9999"),
        (
            "TS",
            LogicalType::Timestamp,
            "TIMESTAMP",
            "2024-02-29 12:34:56.7891",
        ),
        (
            "TMZ",
            LogicalType::Native,
            "TIME WITH TIME ZONE",
            "10:00:00.0000 Europe/Madrid",
        ),
        (
            "TSZ",
            LogicalType::Native,
            "TIMESTAMP WITH TIME ZONE",
            "2024-07-01 10:00:00.1234 America/Argentina/ComodRivadavia",
        ),
        ("BO", LogicalType::Bool, "BOOLEAN", "true"),
        ("C", LogicalType::Text, "CHAR(5)", "ab   "),
        ("V", LogicalType::Text, "VARCHAR(20)", "ñandú 漢字 🙂"),
        (
            "O",
            LogicalType::Bytes,
            "CHAR(4) CHARACTER SET OCTETS",
            "\\x00ff10a0",
        ),
        ("BT", LogicalType::Text, "BLOB SUB_TYPE TEXT", "a long text"),
        (
            "BB",
            LogicalType::Bytes,
            "BLOB SUB_TYPE BINARY",
            "\\xdeadbeef",
        ),
        ("BU", LogicalType::Bytes, "BLOB SUB_TYPE -1", "\\x0102"),
    ];
    assert_eq!(schema.columns.len(), expected.len());
    for (i, (name, logical, native, value)) in expected.iter().enumerate() {
        let column = &schema.columns[i];
        assert_eq!(column.name, *name);
        assert_eq!(column.logical, *logical, "{name}");
        assert_eq!(column.native_type, *native, "{name}");
        let origin = column.origin.as_ref().expect("a table column");
        assert_eq!(
            (origin.table.as_str(), origin.column.as_str()),
            (table.as_str(), *name)
        );
        assert_eq!(text(&read.rows[0][i]), *value, "{name}");
        // The second row is all NULL past its first column, whatever the type.
        if i > 0 {
            assert_eq!(read.rows[1][i], Value::Null, "{name}");
        }
    }

    // An expression has no table column to come from.
    let expression = run(c.as_ref(), "SELECT 1 + 1 AS TWO FROM RDB$DATABASE").await;
    let column = &expression.schema.unwrap().columns[0];
    assert_eq!(
        (column.name.as_str(), column.origin.is_none()),
        ("TWO", true)
    );
    run(c.as_ref(), &format!("DROP TABLE {table}")).await;
}

/// `SET TRANSACTION` opens a transaction that `COMMIT` and `ROLLBACK` end; with none open,
/// each statement commits on its own, and a failed one changes nothing.
#[tokio::test]
async fn transactions_are_the_users_and_statements_commit_on_their_own() {
    let _turn = TURN.lock().await;
    let Some(server) = server() else { return };
    let c = connect(&server, false).await;
    let table = unique("TX");
    run(
        c.as_ref(),
        &format!("RECREATE TABLE {table} (ID INTEGER NOT NULL)"),
    )
    .await;

    assert_eq!(c.transaction_state().await.unwrap(), TransactionState::Idle);
    run(c.as_ref(), "SET TRANSACTION").await;
    assert_eq!(c.transaction_state().await.unwrap(), TransactionState::Open);
    let again = refused(c.as_ref(), "SET TRANSACTION").await;
    assert!(again.contains("open already"), "{again}");
    run(c.as_ref(), &format!("INSERT INTO {table} VALUES (1)")).await;
    run(c.as_ref(), "SAVEPOINT A").await;
    run(c.as_ref(), &format!("INSERT INTO {table} VALUES (2)")).await;
    // A savepoint's rollback keeps the transaction and the work before it.
    run(c.as_ref(), "ROLLBACK TO SAVEPOINT A").await;
    assert_eq!(c.transaction_state().await.unwrap(), TransactionState::Open);
    assert_eq!(count(c.as_ref(), &table).await, "1");
    run(c.as_ref(), "ROLLBACK").await;
    assert_eq!(c.transaction_state().await.unwrap(), TransactionState::Idle);
    assert_eq!(count(c.as_ref(), &table).await, "0");

    run(c.as_ref(), "SET TRANSACTION ISOLATION LEVEL SNAPSHOT").await;
    run(c.as_ref(), &format!("INSERT INTO {table} VALUES (3)")).await;
    run(c.as_ref(), "COMMIT RETAIN").await;
    assert_eq!(c.transaction_state().await.unwrap(), TransactionState::Open);
    run(c.as_ref(), &format!("INSERT INTO {table} VALUES (4)")).await;
    run(c.as_ref(), "COMMIT WORK").await;
    assert_eq!(c.transaction_state().await.unwrap(), TransactionState::Idle);
    assert_eq!(count(c.as_ref(), &table).await, "2");

    // Nothing open: a COMMIT has nothing to end, and each statement is its own transaction.
    run(c.as_ref(), "COMMIT").await;
    run(c.as_ref(), &format!("INSERT INTO {table} VALUES (5)")).await;
    let failed = refused(c.as_ref(), &format!("INSERT INTO {table} VALUES (NULL)")).await;
    assert!(failed.contains("ID"), "{failed}");
    assert_eq!(count(c.as_ref(), &table).await, "3");

    // A change of metadata that fails at commit is an error, never a statement done.
    let procedure = unique("TXP");
    run(
        c.as_ref(),
        &format!("CREATE OR ALTER PROCEDURE {procedure} AS BEGIN DELETE FROM {table}; END"),
    )
    .await;
    let in_use = refused(c.as_ref(), &format!("DROP TABLE {table}")).await;
    assert!(in_use.to_lowercase().contains("metadata"), "{in_use}");
    run(c.as_ref(), &format!("DROP PROCEDURE {procedure}")).await;
    // The procedure this session compiled keeps the table in use while the session lives.
    drop(c);
    let c = connect(&server, false).await;
    run(c.as_ref(), &format!("DROP TABLE {table}")).await;

    // The server's own SQLCODE and message.
    match try_run(c.as_ref(), "SELECT * FROM NO_SUCH_TABLE_ANYWHERE", &[]).await {
        Err(DriverError::Database { code, message, .. }) => {
            assert_eq!(code.as_deref(), Some("-204"));
            assert!(message.contains("NO_SUCH_TABLE_ANYWHERE"), "{message}");
        }
        other => panic!("{:?}", other.map(|o| o.rows)),
    }
}

/// On a read-only connection every transaction is read-only: the server refuses writes,
/// and a `SET TRANSACTION` the server would make writable is rolled back and refused.
#[tokio::test]
async fn a_read_only_connection_has_only_read_only_transactions() {
    let _turn = TURN.lock().await;
    let Some(server) = server() else { return };
    let writer = connect(&server, false).await;
    let table = unique("RO");
    let sequence = unique("ROS");
    let procedure = unique("ROP");
    run(
        writer.as_ref(),
        &format!("RECREATE TABLE {table} (ID INTEGER)"),
    )
    .await;
    run(writer.as_ref(), &format!("INSERT INTO {table} VALUES (0)")).await;
    run(writer.as_ref(), &format!("RECREATE SEQUENCE {sequence}")).await;
    run(
        writer.as_ref(),
        &format!(
            "CREATE OR ALTER PROCEDURE {procedure} AS BEGIN \
             IN AUTONOMOUS TRANSACTION DO INSERT INTO {table} VALUES (1); END"
        ),
    )
    .await;

    let reader = connect(&server, true).await;
    let r = reader.as_ref();
    for write in [
        format!("INSERT INTO {table} VALUES (1)"),
        format!("UPDATE {table} SET ID = 2"),
        format!("DELETE FROM {table}"),
        format!("CREATE TABLE {table}_X (ID INTEGER)"),
        // An autonomous transaction is as read-only as the one it runs in.
        format!("EXECUTE PROCEDURE {procedure}"),
    ] {
        let message = refused(r, &write).await;
        assert!(
            message.contains("read-only transaction"),
            "{write}: {message}"
        );
    }
    for writable in ["SET TRANSACTION", "SET TRANSACTION READ WRITE"] {
        let message = refused(r, writable).await;
        assert!(
            message.contains("this connection is read-only"),
            "{message}"
        );
        assert_eq!(r.transaction_state().await.unwrap(), TransactionState::Idle);
    }
    run(r, "SET TRANSACTION READ ONLY").await;
    assert_eq!(r.transaction_state().await.unwrap(), TransactionState::Open);
    let read_only = run(
        r,
        "SELECT MON$READ_ONLY FROM MON$TRANSACTIONS WHERE MON$TRANSACTION_ID = CURRENT_TRANSACTION",
    )
    .await;
    assert_eq!(text(&read_only.rows[0][0]), "1");
    run(r, "ROLLBACK").await;

    // What a read-only transaction still changes, which SpelaionDB's classification has to
    // refuse for agents: a sequence moves on.
    let next = run(
        r,
        &format!("SELECT NEXT VALUE FOR {sequence} FROM RDB$DATABASE"),
    )
    .await;
    assert_eq!(text(&next.rows[0][0]), "1");
    let gen_id = run(
        r,
        &format!("SELECT GEN_ID({sequence}, 1) FROM RDB$DATABASE"),
    )
    .await;
    assert_eq!(text(&gen_id.rows[0][0]), "2");

    // A session that read the table keeps it in use until it ends.
    drop(reader);
    drop(writer);
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let writer = connect(&server, false).await;
    run(writer.as_ref(), &format!("DROP PROCEDURE {procedure}")).await;
    run(writer.as_ref(), &format!("DROP SEQUENCE {sequence}")).await;
    run(writer.as_ref(), &format!("DROP TABLE {table}")).await;
}

/// `RETURNING`, `EXECUTE PROCEDURE` and `EXECUTE BLOCK` return their rows; bound values are
/// the server's to convert.
#[tokio::test]
async fn returning_procedures_blocks_and_bound_values() {
    let _turn = TURN.lock().await;
    let Some(server) = server() else { return };
    let c = connect(&server, false).await;
    let table = unique("RET");
    let procedure = unique("RETP");
    run(
        c.as_ref(),
        &format!(
            "RECREATE TABLE {table} (ID INTEGER GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, \
             NAME VARCHAR(20), AMOUNT NUMERIC(18,2))"
        ),
    )
    .await;
    let returned = run(
        c.as_ref(),
        &format!("INSERT INTO {table} (NAME) VALUES ('a') RETURNING ID, NAME"),
    )
    .await;
    assert_eq!(
        returned
            .rows
            .iter()
            .map(|r| r.iter().map(text).collect())
            .collect::<Vec<Vec<_>>>(),
        [["1", "a"]]
    );

    let bound = try_run(
        c.as_ref(),
        &format!("INSERT INTO {table} (NAME, AMOUNT) VALUES (?, ?)"),
        &["b", "12345678901234.56"],
    )
    .await
    .unwrap();
    assert_eq!(bound.affected, Some(1));
    let read = try_run(
        c.as_ref(),
        &format!("SELECT AMOUNT FROM {table} WHERE NAME = ?"),
        &["b"],
    )
    .await
    .unwrap();
    assert_eq!(text(&read.rows[0][0]), "12345678901234.56");

    let block = run(
        c.as_ref(),
        "EXECUTE BLOCK RETURNS (N INTEGER) AS BEGIN N = 1; SUSPEND; N = 2; SUSPEND; N = 3; SUSPEND; END",
    )
    .await;
    // Three rows, in batches of two.
    assert_eq!(
        block.rows.iter().map(|r| text(&r[0])).collect::<Vec<_>>(),
        ["1", "2", "3"]
    );

    run(
        c.as_ref(),
        &format!(
            "CREATE OR ALTER PROCEDURE {procedure} (X INTEGER) RETURNS (Y INTEGER) AS \
             BEGIN Y = X * 2; END"
        ),
    )
    .await;
    let executed = run(c.as_ref(), &format!("EXECUTE PROCEDURE {procedure}(21)")).await;
    assert_eq!(text(&executed.rows[0][0]), "42");

    let updated = run(
        c.as_ref(),
        &format!("UPDATE {table} SET NAME = NAME || '!'"),
    )
    .await;
    assert_eq!(updated.affected, Some(2));
    run(c.as_ref(), &format!("DROP PROCEDURE {procedure}")).await;
    run(c.as_ref(), &format!("DROP TABLE {table}")).await;
    assert!(c.server_version().await.unwrap().starts_with("Firebird 5."));
}

/// The explorer: relations, their columns, keys, indexes and checks, what references a
/// table, and the rest of the database.
#[tokio::test]
async fn the_explorer_reads_the_catalog() {
    let _turn = TURN.lock().await;
    let Some(server) = server() else { return };
    let c = connect(&server, false).await;
    let parent = unique("PARENT");
    let child = unique("CHILD");
    let view = unique("V");
    let sequence = unique("SEQ");
    let domain = unique("DOM");
    let trigger = unique("TRG");
    let procedure = unique("PRC");
    for ddl in [
        format!("CREATE DOMAIN {domain} AS VARCHAR(10) DEFAULT 'x' NOT NULL"),
        format!(
            "CREATE TABLE {parent} (ID INTEGER NOT NULL, CODE {domain}, \
             CONSTRAINT {parent}_PK PRIMARY KEY (ID), CONSTRAINT {parent}_UQ UNIQUE (CODE))"
        ),
        format!(
            "CREATE TABLE {child} (ID BIGINT GENERATED BY DEFAULT AS IDENTITY, \
             PARENT_ID INTEGER, \"Mixed Case\" NUMERIC(9,2) DEFAULT 0, \
             CONSTRAINT {child}_FK FOREIGN KEY (PARENT_ID) REFERENCES {parent} (ID), \
             CONSTRAINT {child}_CK CHECK (\"Mixed Case\" >= 0))"
        ),
        format!("CREATE DESCENDING INDEX {child}_IX ON {child} (PARENT_ID)"),
        format!("COMMENT ON TABLE {parent} IS 'the parents'"),
        format!("CREATE VIEW {view} AS SELECT ID FROM {parent}"),
        format!("CREATE SEQUENCE {sequence}"),
        format!("CREATE TRIGGER {trigger} FOR {child} BEFORE INSERT AS BEGIN END"),
        format!("CREATE PROCEDURE {procedure} AS BEGIN END"),
    ] {
        run(c.as_ref(), &ddl).await;
    }

    assert_eq!(c.list_schemas().await.unwrap()[0].name, SCHEMA);
    let objects = c.list_objects(SCHEMA).await.unwrap();
    let kind = |name: &str| objects.iter().find(|o| o.name == name).map(|o| o.kind);
    assert_eq!(kind(&parent), Some(ObjectKind::Table));
    assert_eq!(kind(&view), Some(ObjectKind::View));
    assert!(objects.iter().all(|o| !o.name.starts_with("RDB$")));
    assert_eq!(
        objects
            .iter()
            .find(|o| o.name == parent)
            .unwrap()
            .comment
            .as_deref(),
        Some("the parents")
    );

    let table = c.describe_table(SCHEMA, &child).await.unwrap();
    let columns: Vec<(&str, &str, bool, Option<&str>)> = table
        .columns
        .iter()
        .map(|c| {
            (
                c.name.as_str(),
                c.native_type.as_str(),
                c.nullable,
                c.default.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        columns,
        [
            (
                "ID",
                "BIGINT",
                false,
                Some("GENERATED BY DEFAULT AS IDENTITY")
            ),
            ("PARENT_ID", "INTEGER", true, None),
            ("Mixed Case", "NUMERIC(9,2)", true, Some("0")),
        ]
    );
    assert_eq!(table.foreign_keys.len(), 1);
    let fk = &table.foreign_keys[0];
    assert_eq!(
        (
            fk.columns.as_slice(),
            fk.referenced_table.as_str(),
            fk.referenced_columns.as_slice()
        ),
        (
            &["PARENT_ID".to_string()][..],
            parent.as_str(),
            &["ID".to_string()][..]
        )
    );
    let check = table
        .constraints
        .iter()
        .find(|c| c.name.as_deref() == Some(&format!("{child}_CK")))
        .expect("the check");
    assert_eq!(check.definition, "CHECK (\"Mixed Case\" >= 0)");
    let index = table
        .indexes
        .iter()
        .find(|i| i.name == format!("{child}_IX"))
        .expect("the index");
    assert_eq!(
        index.definition,
        format!("CREATE DESCENDING INDEX {child}_IX ON {child} (PARENT_ID)")
    );

    let parent_table = c.describe_table(SCHEMA, &parent).await.unwrap();
    assert_eq!(parent_table.primary_key, ["ID"]);
    let code = &parent_table.columns[1];
    assert_eq!(
        (
            code.native_type.as_str(),
            code.nullable,
            code.default.as_deref()
        ),
        ("VARCHAR(10)", false, Some("'x'"))
    );
    assert!(parent_table.indexes.iter().any(|i| i.primary));

    let referencing = c.list_referencing_keys(SCHEMA, &parent).await.unwrap();
    assert_eq!(referencing.len(), 1);
    assert_eq!(referencing[0].table, child);

    let all = c.list_columns(SCHEMA).await.unwrap();
    assert!(
        all.iter()
            .any(|col| col.table == child && col.name == "Mixed Case")
    );

    let others = c.list_schema_objects(SCHEMA).await.unwrap();
    let find = |name: &str| others.iter().find(|o| o.name == name);
    assert_eq!(find(&sequence).unwrap().kind, SchemaObjectKind::Sequence);
    assert_eq!(find(&domain).unwrap().kind, SchemaObjectKind::Domain);
    assert_eq!(find(&procedure).unwrap().kind, SchemaObjectKind::Procedure);
    let trigger_object = find(&trigger).unwrap();
    assert_eq!(
        (trigger_object.kind, trigger_object.detail.as_deref()),
        (SchemaObjectKind::Trigger, Some(child.as_str()))
    );

    for ddl in [
        format!("DROP PROCEDURE {procedure}"),
        format!("DROP TRIGGER {trigger}"),
        format!("DROP SEQUENCE {sequence}"),
        format!("DROP VIEW {view}"),
        format!("DROP TABLE {child}"),
        format!("DROP TABLE {parent}"),
        format!("DROP DOMAIN {domain}"),
    ] {
        run(c.as_ref(), &ddl).await;
    }
}

/// What the client cannot do is said when connecting.
#[tokio::test]
async fn a_wrong_login_says_why() {
    let _turn = TURN.lock().await;
    let Some((host, port)) = server() else { return };
    let params = ConnectParams {
        host,
        port,
        user: "spelaion".into(),
        password: Some(Secret::new("not the password")),
        database: DATABASE.into(),
        ..Default::default()
    };
    let error = FirebirdDriver
        .connect(&params)
        .await
        .err()
        .expect("refused");
    assert!(matches!(error, DriverError::Connection(_)), "{error}");
    assert!(!error.to_string().contains("not the password"));
}

/// A server whose wire is not encrypted (`WireCrypt = Disabled`) has the client log in
/// during the attach: the user's name is uppercased there too, as the server keeps it.
#[tokio::test]
async fn a_server_with_wire_encryption_disabled_logs_in() {
    let Ok(addr) = std::env::var("SPELAION_TEST_FIREBIRD_PLAIN") else {
        eprintln!("SPELAION_TEST_FIREBIRD_PLAIN not set: test skipped");
        return;
    };
    let (host, port) = addr.rsplit_once(':').expect("host:port");
    let server = (host.to_string(), port.parse().expect("a port"));
    let c = connect(&server, false).await;
    assert_eq!(count(c.as_ref(), "RDB$DATABASE").await, "1");
    let params = ConnectParams {
        host: server.0.clone(),
        port: server.1,
        user: "spelaion".into(),
        password: Some(Secret::new("not the password")),
        database: DATABASE.into(),
        ..Default::default()
    };
    let error = FirebirdDriver
        .connect(&params)
        .await
        .err()
        .expect("refused");
    assert!(matches!(error, DriverError::Connection(_)), "{error}");
}

/// Runs for minutes unless it is cancelled: about 10^9 rows (RDB$FIELDS has about 180).
const SLOW: &str = "SELECT COUNT(*) FROM RDB$FIELDS a CROSS JOIN RDB$FIELDS b \
     CROSS JOIN RDB$FIELDS c CROSS JOIN RDB$FIELDS d";

/// How a statement ended: done, or the error it ended with.
async fn ending(c: &dyn Connection, sql: &str) -> Result<(), DriverError> {
    let mut events = c.execute(sql, &ExecOptions::default()).await?;
    while let Some(event) = events.next().await {
        if let ExecEvent::Done { .. } = event? {
            return Ok(());
        }
    }
    panic!("{sql}: no Done and no error");
}

/// The error a statement's events ended with, if any.
async fn last_error(events: &mut spelaion_driver_api::EventStream) -> Option<DriverError> {
    let mut last = None;
    while let Some(event) = events.next().await {
        if let Err(e) = event {
            last = Some(e);
        }
    }
    last
}

/// Starts `sql`, cancels it after `after`, and says how it ended and when.
async fn cancelled_after(
    c: &dyn Connection,
    sql: &str,
    after: Duration,
) -> (Result<(), DriverError>, Duration) {
    let started = Instant::now();
    let cancel = c.cancel_handle();
    let (ended, cancelled) = tokio::join!(
        tokio::time::timeout(Duration::from_secs(30), ending(c, sql)),
        async {
            tokio::time::sleep(after).await;
            cancel.cancel().await
        }
    );
    cancelled.expect("the cancel is answered");
    let ended = ended.unwrap_or_else(|_| panic!("{sql}: went on running after the cancel"));
    (ended, started.elapsed())
}

/// The transactions the session has open on the server, besides the one the query runs in.
async fn others_open(c: &dyn Connection) -> String {
    let open = run(
        c,
        "SELECT COUNT(*) - 1 FROM MON$TRANSACTIONS WHERE MON$ATTACHMENT_ID = CURRENT_CONNECTION",
    )
    .await;
    text(&open.rows[0][0])
}

/// A long statement stops on cancel, with wire encryption on and off, and the connection goes
/// on: in a transaction of its own (rolled back, nothing left open) and in the user's (which
/// stays open, with what ran before it).
#[tokio::test]
async fn a_long_statement_stops_on_cancel_and_the_connection_goes_on() {
    let _turn = TURN.lock().await;
    let servers = every_server();
    if servers.is_empty() {
        return;
    }
    for (label, server) in servers {
        let c = connect(&server, false).await;
        assert!(c.capabilities().cancel, "{label}");

        let (ended, took) = cancelled_after(c.as_ref(), SLOW, Duration::from_millis(500)).await;
        assert!(
            matches!(ended, Err(DriverError::Cancelled)),
            "{label}: {ended:?}"
        );
        assert!(
            took < Duration::from_secs(10),
            "{label}: stopped after {took:?}"
        );
        assert!(!c.is_closed(), "{label}");
        assert_eq!(
            c.transaction_state().await.unwrap(),
            TransactionState::Idle,
            "{label}"
        );
        assert_eq!(count(c.as_ref(), "RDB$DATABASE").await, "1", "{label}");
        assert_eq!(others_open(c.as_ref()).await, "0", "{label}");

        // A write that is cancelled half-way: undone, and its transaction rolled back.
        let table = unique("CANCEL");
        run(
            c.as_ref(),
            &format!("RECREATE TABLE {table} (ID INTEGER NOT NULL, N BIGINT)"),
        )
        .await;
        run(
            c.as_ref(),
            &format!("INSERT INTO {table} SELECT ROW_NUMBER() OVER (), 0 FROM RDB$FIELDS a CROSS JOIN RDB$FIELDS b"),
        )
        .await;
        let slow_update = format!(
            "UPDATE {table} SET N = (SELECT COUNT(*) FROM RDB$FIELDS a CROSS JOIN RDB$FIELDS b)"
        );
        let (ended, _) =
            cancelled_after(c.as_ref(), &slow_update, Duration::from_millis(500)).await;
        assert!(
            matches!(ended, Err(DriverError::Cancelled)),
            "{label}: {ended:?}"
        );
        assert_eq!(others_open(c.as_ref()).await, "0", "{label}");
        let changed = run(
            c.as_ref(),
            &format!("SELECT COUNT(*) FROM {table} WHERE N <> 0"),
        )
        .await;
        assert_eq!(text(&changed.rows[0][0]), "0", "{label}");

        // In the user's transaction: the statement is undone, the transaction and what ran
        // before it stay.
        run(c.as_ref(), "SET TRANSACTION").await;
        run(c.as_ref(), &format!("INSERT INTO {table} VALUES (-1, 1)")).await;
        let (ended, _) =
            cancelled_after(c.as_ref(), &slow_update, Duration::from_millis(500)).await;
        assert!(
            matches!(ended, Err(DriverError::Cancelled)),
            "{label}: {ended:?}"
        );
        assert_eq!(
            c.transaction_state().await.unwrap(),
            TransactionState::Open,
            "{label}"
        );
        let changed = run(
            c.as_ref(),
            &format!("SELECT COUNT(*) FROM {table} WHERE N <> 0"),
        )
        .await;
        assert_eq!(text(&changed.rows[0][0]), "1", "{label}");
        run(c.as_ref(), "COMMIT").await;
        assert_eq!(
            c.transaction_state().await.unwrap(),
            TransactionState::Idle,
            "{label}"
        );
        let kept = run(
            c.as_ref(),
            &format!("SELECT COUNT(*) FROM {table} WHERE ID = -1"),
        )
        .await;
        assert_eq!(text(&kept.rows[0][0]), "1", "{label}");

        // Nothing holds the table: no statement or transaction was left behind.
        run(c.as_ref(), &format!("DROP TABLE {table}")).await;
    }
}

/// SDB-857: a server that does not stop got a cancel every 10 ms. Here it is reached through a local
/// port that keeps what the plugin sends once the statement runs, which is only its cancels, and
/// lets it go after a while.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_that_does_not_stop_is_asked_slowly_and_stops_later() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let _turn = TURN.lock().await;
    for (label, (host, port)) in every_server() {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let local = listener.local_addr().unwrap().port();
        let holds = Arc::new(AtomicBool::new(false));
        let cancels = Arc::new(AtomicUsize::new(0));
        let (held, counted) = (holds.clone(), cancels.clone());
        tokio::spawn(async move {
            let (client, _) = listener.accept().await.unwrap();
            let server = tokio::net::TcpStream::connect((host.as_str(), port))
                .await
                .unwrap();
            let (mut from_client, mut to_client) = client.into_split();
            let (mut from_server, mut to_server) = server.into_split();
            tokio::spawn(async move {
                let _ = tokio::io::copy(&mut from_server, &mut to_client).await;
            });
            let mut kept = Vec::new();
            let mut buffer = vec![0; 65_536];
            while let Ok(read) = from_client.read(&mut buffer).await {
                if read == 0 {
                    return;
                }
                kept.extend_from_slice(&buffer[..read]);
                if held.load(Ordering::SeqCst) {
                    counted.fetch_add(1, Ordering::SeqCst);
                    continue;
                }
                to_server.write_all(&kept).await.unwrap();
                kept.clear();
            }
        });
        let c = connect(&("127.0.0.1".into(), local), false).await;
        let cancel = c.cancel_handle();
        let (ended, asked) = tokio::join!(
            tokio::time::timeout(Duration::from_secs(30), ending(c.as_ref(), SLOW)),
            async {
                tokio::time::sleep(Duration::from_millis(500)).await;
                holds.store(true, Ordering::SeqCst);
                cancel.cancel().await.unwrap();
                tokio::time::sleep(Duration::from_millis(8500)).await;
                holds.store(false, Ordering::SeqCst);
                cancels.load(Ordering::SeqCst)
            }
        );
        assert!((4..=7).contains(&asked), "{label}: asked {asked} times");
        let ended = ended.unwrap_or_else(|_| panic!("{label}: it went on running"));
        assert!(
            matches!(ended, Err(DriverError::Cancelled)),
            "{label}: {ended:?}"
        );
        // The next statement is not cancelled by any of those.
        assert_eq!(count(c.as_ref(), "RDB$DATABASE").await, "1", "{label}");
    }
}

/// A cancel stops what was sent before it, queued or running, and never what is sent after
/// it: not when nothing runs, and not when it reaches the server as a statement ends, which
/// Firebird would otherwise keep for the attachment's next call.
#[tokio::test]
async fn a_cancel_never_reaches_what_is_sent_after_it() {
    let _turn = TURN.lock().await;
    let servers = every_server();
    if servers.is_empty() {
        return;
    }
    for (label, server) in servers {
        let c = connect(&server, false).await;
        let cancel = c.cancel_handle();

        // Nothing runs.
        cancel.cancel().await.unwrap();
        assert_eq!(count(c.as_ref(), "RDB$DATABASE").await, "1", "{label}");

        // One running and one queued behind it: both were sent before the cancel.
        let opts = ExecOptions::default();
        let mut running = c.execute(SLOW, &opts).await.unwrap();
        let mut queued = c
            .execute("SELECT 1 FROM RDB$DATABASE", &opts)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        cancel.cancel().await.unwrap();
        let first = tokio::time::timeout(Duration::from_secs(30), last_error(&mut running))
            .await
            .expect("the running statement stops");
        assert!(
            matches!(first, Some(DriverError::Cancelled)),
            "{label}: {first:?}"
        );
        let second = last_error(&mut queued).await;
        assert!(
            matches!(second, Some(DriverError::Cancelled)),
            "{label}: {second:?}"
        );
        assert_eq!(count(c.as_ref(), "RDB$DATABASE").await, "1", "{label}");

        // A cancel that reaches the server while the rollback of many changes ends, round
        // after round: the statement after it always runs. Each round has a table of its own:
        // the versions a rolled back update leaves make the next update of the same rows slow.
        let table = unique("KEPT");
        for round in 0..3u64 {
            run(
                c.as_ref(),
                &format!("RECREATE TABLE {table} (ID INTEGER NOT NULL, N INTEGER)"),
            )
            .await;
            run(
                c.as_ref(),
                &format!(
                    "INSERT INTO {table} SELECT 0, 0 FROM RDB$FIELDS a CROSS JOIN RDB$FIELDS b"
                ),
            )
            .await;
            run(c.as_ref(), "SET TRANSACTION").await;
            run(c.as_ref(), &format!("UPDATE {table} SET N = N + 1")).await;
            let (ended, _) =
                cancelled_after(c.as_ref(), "ROLLBACK", Duration::from_millis(round % 3)).await;
            // The cancel may stop the rollback or come too late for it: either is right.
            match ended {
                Ok(()) => {}
                Err(DriverError::Cancelled) => {
                    run(c.as_ref(), "ROLLBACK").await;
                }
                Err(other) => panic!("{label}, round {round}: {other}"),
            }
            assert_eq!(
                c.transaction_state().await.unwrap(),
                TransactionState::Idle,
                "{label}"
            );
            let next = try_run(c.as_ref(), "SELECT 1 FROM RDB$DATABASE", &[]).await;
            assert!(next.is_ok(), "{label}, round {round}: {:?}", next.err());
        }
        assert_eq!(others_open(c.as_ref()).await, "0", "{label}");
        run(c.as_ref(), &format!("DROP TABLE {table}")).await;
    }
}

/// SDB-873: in the user's transaction a write that has run stays, and one that said "cancelled"
/// was run again. A cancel lands on the rows it returns, and around the moment it ends.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_that_has_run_in_the_users_transaction_never_says_it_was_cancelled() {
    let _turn = TURN.lock().await;
    for (label, server) in every_server() {
        let c = connect(&server, false).await;
        let c = c.as_ref();
        let table = unique("RAN");
        run(
            c,
            &format!("RECREATE TABLE {table} (ID INTEGER, N INTEGER)"),
        )
        .await;
        let insert =
            format!("INSERT INTO {table} SELECT 0, 0 FROM RDB$FIELDS a CROSS JOIN RDB$FIELDS b");
        run(c, &insert).await;
        let rows: u64 = count(c, &table).await.parse().unwrap();

        // Its rows are being read: every one of them is changed by then.
        run(c, "SET TRANSACTION").await;
        let opts = ExecOptions {
            batch_size: 100,
            ..Default::default()
        };
        let update = format!("UPDATE {table} SET N = 1 RETURNING N");
        let mut events = c.execute(&update, &opts).await.unwrap();
        let (mut read, mut done) = (0, false);
        while let Some(event) = events.next().await {
            match event.unwrap_or_else(|e| panic!("{label}: {e:?}")) {
                ExecEvent::Batch(batch) => {
                    if read == 0 {
                        c.cancel_handle().cancel().await.unwrap();
                    }
                    read += batch.num_rows() as u64;
                }
                ExecEvent::Done { .. } => done = true,
                _ => {}
            }
        }
        assert!(done && read == rows, "{label}: {read} of {rows} rows");
        let changed = count(c, &format!("{table} WHERE N = 1")).await;
        assert_eq!(changed, rows.to_string(), "{label}");
        run(c, "ROLLBACK").await;

        // Around its end, whichever comes first: what it says is what it did.
        run(c, "SET TRANSACTION").await;
        let started = Instant::now();
        run(c, &insert).await;
        let takes = started.elapsed();
        run(c, "ROLLBACK").await;
        for round in 0..10u32 {
            run(c, "SET TRANSACTION").await;
            let after = takes * (13 + round) / 20;
            let (ended, _) = cancelled_after(c, &insert, after).await;
            let there: u64 = count(c, &table).await.parse().unwrap();
            match ended {
                Ok(()) => assert_eq!(there, 2 * rows, "{label}, round {round}"),
                Err(DriverError::Cancelled) => assert_eq!(there, rows, "{label}, round {round}"),
                Err(e) => panic!("{label}, round {round}: {e:?}"),
            }
            run(c, "ROLLBACK").await;
        }
        run(c, &format!("DROP TABLE {table}")).await;
    }
}

/// A block, or a procedure whose rows are read, goes on working after its first row, so with rows
/// changed and sent it can still be stopped. A write that returns rows cannot (the test before), and
/// the server calls them all a select. In the user's transaction what it wrote until then stays, for
/// the user to undo (SDB-881); in one of its own it is undone.
#[tokio::test(flavor = "multi_thread")]
async fn a_block_or_a_procedure_that_writes_and_returns_rows_stops_on_cancel() {
    let _turn = TURN.lock().await;
    for (label, server) in every_server() {
        let c = connect(&server, false).await;
        let c = c.as_ref();
        let table = unique("BLOCK");
        run(c, &format!("RECREATE TABLE {table} (ID INTEGER)")).await;
        let procedure = unique("WRITES");
        let body = format!(
            "RETURNS (N BIGINT) AS BEGIN \
             INSERT INTO {table} VALUES (1); N = 1; SUSPEND; \
             N = 0; WHILE (N < 100000000000) DO N = N + 1; SUSPEND; END"
        );
        run(c, &format!("CREATE PROCEDURE {procedure} {body}")).await;
        for sql in [
            format!("/* insert */ EXECUTE BLOCK {body}"),
            format!("SELECT N FROM {procedure}"),
        ] {
            for own in [false, true] {
                if !own {
                    run(c, "SET TRANSACTION").await;
                }
                let (ended, took) = cancelled_after(c, &sql, Duration::from_millis(500)).await;
                assert!(
                    matches!(ended, Err(DriverError::Cancelled)),
                    "{label}, {sql}: {ended:?}"
                );
                assert!(took < Duration::from_secs(5), "{label}, {sql}: {took:?}");
                if !own {
                    assert_eq!(count(c, &table).await, "1", "{label}, {sql}");
                    run(c, "ROLLBACK").await;
                }
                assert_eq!(count(c, &table).await, "0", "{label}, {sql}, own {own}");
            }
        }
        run(c, &format!("DROP PROCEDURE {procedure}")).await;
        run(c, &format!("DROP TABLE {table}")).await;
    }
}

/// What a local port in front of the server without wire encryption does.
#[derive(Clone, Copy, PartialEq)]
enum Line {
    Passes,
    /// Holds the question of how many rows a statement changed until a cancel arrives. If cancels
    /// are not held by then, it answers what Firebird does with one it kept: "cancelled".
    KeepsACancel,
    /// Stays open, and nothing goes through.
    Dead,
}

/// A connection through such a port, what sets its line, and whether the port's end was closed.
/// `None` without the server.
async fn through_a_line() -> Option<(
    Box<dyn Connection>,
    tokio::sync::watch::Sender<Line>,
    tokio::sync::watch::Receiver<&'static str>,
)> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let (_, (host, port)) = every_server()
        .into_iter()
        .find(|(label, _)| *label == "plain")?;
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let local = listener.local_addr().unwrap().port();
    let (line, now) = tokio::sync::watch::channel(Line::Passes);
    let (says, state) = tokio::sync::watch::channel("open");
    tokio::spawn(async move {
        let (mut client, _) = listener.accept().await.unwrap();
        let mut server = tokio::net::TcpStream::connect((host.as_str(), port))
            .await
            .unwrap();
        // `op_cancel` (91) of a kind, and `op_info_sql` (70).
        let cancel = |kind: u8| [0, 0, 0, 91, 0, 0, 0, kind];
        let has = |sent: &[u8], packet: &[u8]| sent.windows(packet.len()).any(|w| w == packet);
        let (mut asked, mut answered) = (vec![0; 65_536], vec![0; 65_536]);
        let mut held = false;
        loop {
            tokio::select! {
                read = client.read(&mut asked) => {
                    let read = read.unwrap_or(0);
                    if read == 0 {
                        says.send_replace("closed");
                        return;
                    }
                    let sent = &asked[..read];
                    let line = *now.borrow(); match line {
                        Line::Dead => continue,
                        Line::Passes => {}
                        Line::KeepsACancel => {
                            held = (held && !has(sent, &cancel(2))) || has(sent, &cancel(1));
                            if has(sent, &[0, 0, 0, 70]) {
                                says.send_replace("asked");
                                let mut raise = [0; 8];
                                client.read_exact(&mut raise).await.unwrap();
                                assert_eq!(raise, cancel(3));
                                if !held {
                                    // `op_response` with `isc_cancelled` (335544794).
                                    let mut answer = vec![0, 0, 0, 9];
                                    answer.extend([0; 16]);
                                    answer.extend([0, 0, 0, 1]);
                                    answer.extend(335_544_794u32.to_be_bytes());
                                    answer.extend([0; 4]);
                                    client.write_all(&answer).await.unwrap();
                                    continue;
                                }
                            }
                        }
                    }
                    server.write_all(sent).await.unwrap();
                }
                read = server.read(&mut answered) => {
                    let read = read.unwrap_or(0);
                    if *now.borrow() == Line::Dead {
                        continue;
                    }
                    if read == 0 {
                        return;
                    }
                    client.write_all(&answered[..read]).await.unwrap();
                }
            }
        }
    });
    let c = connect(&("127.0.0.1".into(), local), false).await;
    Some((c, line, state))
}

/// SDB-873: the cancel came as the write ended, and cut the question of how many rows it changed.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_that_lands_on_the_count_of_a_write_does_not_undo_what_it_says() {
    let _turn = TURN.lock().await;
    let Some((c, line, mut state)) = through_a_line().await else {
        return;
    };
    let table = unique("COUNTED");
    run(c.as_ref(), &format!("RECREATE TABLE {table} (ID INTEGER)")).await;
    run(c.as_ref(), "SET TRANSACTION").await;
    let insert = format!("INSERT INTO {table} VALUES (1)");
    line.send_replace(Line::KeepsACancel);
    let cancel = c.cancel_handle();
    let (outcome, ()) = tokio::join!(try_run(c.as_ref(), &insert, &[]), async {
        state.wait_for(|s| *s == "asked").await.unwrap();
        cancel.cancel().await.unwrap();
    });
    line.send_replace(Line::Passes);
    let outcome = outcome.unwrap_or_else(|e| panic!("{e:?}"));
    assert_eq!(outcome.affected, Some(1));
    run(c.as_ref(), "COMMIT").await;
    assert_eq!(count(c.as_ref(), &table).await, "1");
    run(c.as_ref(), &format!("DROP TABLE {table}")).await;
}

/// SDB-873: with the line dead and nobody waiting, the cancels and the connection stayed until the
/// program ended.
#[tokio::test(flavor = "multi_thread")]
async fn a_dead_line_that_nobody_waits_for_is_closed() {
    let _turn = TURN.lock().await;
    let Some((c, line, mut state)) = through_a_line().await else {
        return;
    };
    let events = c.execute(SLOW, &ExecOptions::default()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    line.send_replace(Line::Dead);
    c.cancel_handle().cancel().await.unwrap();
    let left = Instant::now();
    drop((events, c));
    let closed = state.wait_for(|s| *s == "closed");
    tokio::time::timeout(Duration::from_secs(15), closed)
        .await
        .expect("the connection stayed open")
        .unwrap();
    // Not before: a server that is only slow still has its time.
    assert!(
        left.elapsed() > Duration::from_secs(9),
        "{:?}",
        left.elapsed()
    );
}

/// SDB-873: a connection that the server ended was an ordinary error, and the session went on as if
/// it were there.
#[tokio::test(flavor = "multi_thread")]
async fn a_connection_the_server_ends_is_a_lost_connection() {
    let _turn = TURN.lock().await;
    for (label, server) in every_server() {
        let other = connect(&server, false).await;
        for running in [true, false] {
            let c = connect(&server, false).await;
            let id = run(c.as_ref(), "SELECT CURRENT_CONNECTION FROM RDB$DATABASE").await;
            let end = format!(
                "DELETE FROM MON$ATTACHMENTS WHERE MON$ATTACHMENT_ID = {}",
                text(&id.rows[0][0])
            );
            let ended = if running {
                let (ended, _) = tokio::join!(ending(c.as_ref(), SLOW), async {
                    tokio::time::sleep(Duration::from_millis(300)).await;
                    run(other.as_ref(), &end).await
                });
                ended
            } else {
                run(other.as_ref(), &end).await;
                ending(c.as_ref(), "SELECT 1 FROM RDB$DATABASE").await
            };
            assert!(
                matches!(ended, Err(DriverError::Connection(_))),
                "{label}, running {running}: {ended:?}"
            );
            assert!(c.is_closed(), "{label}, running {running}");
        }
    }
}
