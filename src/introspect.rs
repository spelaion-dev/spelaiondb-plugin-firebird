//! The explorer's view of a Firebird database, read from its system tables (`RDB$…`).
//!
//! Firebird 3 to 5 have no schemas: every relation of the database is listed in one schema,
//! [`SCHEMA`]. Names come back trimmed (the catalog keeps them in padded `CHAR`s) and are
//! passed to the server as bound values, never written into the query. Nothing here reads a
//! table's rows: Firebird keeps no cheap row estimate, so none is given.

use rsfbclient_core::SqlType;
use spelaion_driver_api::{
    ColumnInfo, ConstraintInfo, ConstraintKind, ForeignKeyInfo, IndexInfo, ObjectInfo, ObjectKind,
    ReferencingKey, Result, SchemaColumn, SchemaInfo, SchemaObject, SchemaObjectKind, TableInfo,
};

use crate::exec::Session;

/// The one schema every relation is listed in. SpelaionDB's core leaves it out of the names
/// it writes, as it does with Spanner's default schema.
pub const SCHEMA: &str = "default";

pub(crate) fn list_schemas() -> Vec<SchemaInfo> {
    vec![SchemaInfo {
        name: SCHEMA.into(),
        system: false,
    }]
}

/// A value of the catalog as text: names, sources and descriptions.
fn text(value: &SqlType) -> Option<String> {
    match value {
        SqlType::Text(t) => Some(t.trim_end().to_string()),
        SqlType::Integer(i) => Some(i.to_string()),
        SqlType::Null => None,
        SqlType::Binary(b) => Some(String::from_utf8_lossy(b).trim_end().to_string()),
        other => Some(format!("{other:?}")),
    }
}

fn int(value: &SqlType) -> i64 {
    match value {
        SqlType::Integer(i) => *i,
        SqlType::Text(t) => t.trim().parse().unwrap_or(0),
        SqlType::Boolean(b) => i64::from(*b),
        _ => 0,
    }
}

fn name(row: &[SqlType], i: usize) -> String {
    row.get(i).and_then(text).unwrap_or_default()
}

/// A schema other than [`SCHEMA`] holds nothing.
fn ours(schema: &str) -> bool {
    schema == SCHEMA || schema.is_empty()
}

const RELATIONS: &str = "\
SELECT TRIM(r.RDB$RELATION_NAME), COALESCE(r.RDB$RELATION_TYPE, 0), r.RDB$DESCRIPTION \
FROM RDB$RELATIONS r \
WHERE COALESCE(r.RDB$SYSTEM_FLAG, 0) = 0 \
ORDER BY 1";

/// `RDB$RELATION_TYPE`: 0 a table, 1 a view, 2 an external table (a file), 3 a virtual
/// table, 4 and 5 global temporary tables.
fn relation_kind(kind: i64) -> ObjectKind {
    match kind {
        1 => ObjectKind::View,
        2 => ObjectKind::ForeignTable,
        _ => ObjectKind::Table,
    }
}

pub(crate) fn list_objects(session: &mut Session, schema: &str) -> Result<Vec<ObjectInfo>> {
    if !ours(schema) {
        return Ok(Vec::new());
    }
    Ok(session
        .query(RELATIONS, Vec::new())?
        .iter()
        .map(|row| ObjectInfo {
            schema: SCHEMA.into(),
            name: name(row, 0),
            kind: relation_kind(int(&row[1])),
            estimated_rows: None,
            comment: row.get(2).and_then(text).filter(|c| !c.is_empty()),
        })
        .collect())
}

/// The type of a column or domain as Firebird writes it, from `RDB$FIELDS`.
pub(crate) fn catalog_type(
    field_type: i64,
    sub_type: i64,
    length: i64,
    scale: i64,
    precision: i64,
    char_length: Option<i64>,
    charset: i64,
) -> String {
    let numeric = |default_precision: i64| {
        let word = if sub_type == 2 { "DECIMAL" } else { "NUMERIC" };
        let precision = if precision > 0 {
            precision
        } else {
            default_precision
        };
        format!("{word}({precision},{})", -scale)
    };
    let chars = char_length.unwrap_or(length);
    let octets = if charset == 1 {
        " CHARACTER SET OCTETS"
    } else {
        ""
    };
    match field_type {
        7 if sub_type > 0 || scale != 0 => numeric(4),
        8 if sub_type > 0 || scale != 0 => numeric(9),
        16 if sub_type > 0 || scale != 0 => numeric(18),
        26 if sub_type > 0 || scale != 0 => numeric(38),
        7 => "SMALLINT".into(),
        8 => "INTEGER".into(),
        16 => "BIGINT".into(),
        26 => "INT128".into(),
        10 => "FLOAT".into(),
        27 => "DOUBLE PRECISION".into(),
        24 => "DECFLOAT(16)".into(),
        25 => "DECFLOAT(34)".into(),
        12 => "DATE".into(),
        13 => "TIME".into(),
        35 => "TIMESTAMP".into(),
        28 => "TIME WITH TIME ZONE".into(),
        29 => "TIMESTAMP WITH TIME ZONE".into(),
        23 => "BOOLEAN".into(),
        14 => format!("CHAR({chars}){octets}"),
        37 => format!("VARCHAR({chars}){octets}"),
        261 => match sub_type {
            0 => "BLOB SUB_TYPE BINARY".into(),
            1 => "BLOB SUB_TYPE TEXT".into(),
            other => format!("BLOB SUB_TYPE {other}"),
        },
        other => format!("TYPE {other}"),
    }
}

const COLUMNS: &str = "\
SELECT TRIM(rf.RDB$FIELD_NAME), f.RDB$FIELD_TYPE, COALESCE(f.RDB$FIELD_SUB_TYPE, 0), \
f.RDB$FIELD_LENGTH, COALESCE(f.RDB$FIELD_SCALE, 0), COALESCE(f.RDB$FIELD_PRECISION, 0), \
f.RDB$CHARACTER_LENGTH, COALESCE(f.RDB$CHARACTER_SET_ID, 0), \
COALESCE(rf.RDB$NULL_FLAG, f.RDB$NULL_FLAG, 0), \
COALESCE(rf.RDB$DEFAULT_SOURCE, f.RDB$DEFAULT_SOURCE), f.RDB$COMPUTED_SOURCE, \
rf.RDB$IDENTITY_TYPE, rf.RDB$DESCRIPTION \
FROM RDB$RELATION_FIELDS rf JOIN RDB$FIELDS f ON f.RDB$FIELD_NAME = rf.RDB$FIELD_SOURCE \
WHERE rf.RDB$RELATION_NAME = ? \
ORDER BY rf.RDB$FIELD_POSITION";

fn type_of(row: &[SqlType]) -> String {
    catalog_type(
        int(&row[1]),
        int(&row[2]),
        int(&row[3]),
        int(&row[4]),
        int(&row[5]),
        match &row[6] {
            SqlType::Null => None,
            v => Some(int(v)),
        },
        int(&row[7]),
    )
}

/// What a column's value comes from when none is given: its default (`DEFAULT 0` without the
/// word), its identity, or the expression a computed column is.
fn default_of(row: &[SqlType]) -> Option<String> {
    if let Some(computed) = row.get(10).and_then(text).filter(|s| !s.is_empty()) {
        return Some(format!("COMPUTED BY {computed}"));
    }
    match row.get(11).map(int) {
        Some(0) if !matches!(row[11], SqlType::Null) => {
            return Some("GENERATED ALWAYS AS IDENTITY".into());
        }
        Some(1) => return Some("GENERATED BY DEFAULT AS IDENTITY".into()),
        _ => {}
    }
    row.get(9).and_then(text).map(|source| {
        let source = source.trim();
        match source.get(..7) {
            Some(word) if word.eq_ignore_ascii_case("default") => source[7..].trim().to_string(),
            _ => source.to_string(),
        }
    })
}

fn columns(session: &mut Session, table: &str) -> Result<Vec<ColumnInfo>> {
    Ok(session
        .query(COLUMNS, vec![table.to_string()])?
        .iter()
        .map(|row| ColumnInfo {
            name: name(row, 0),
            native_type: type_of(row),
            nullable: int(&row[8]) == 0,
            default: default_of(row),
            comment: row.get(12).and_then(text).filter(|c| !c.is_empty()),
        })
        .collect())
}

const KEYS: &str = "\
SELECT TRIM(rc.RDB$CONSTRAINT_NAME), TRIM(rc.RDB$CONSTRAINT_TYPE), TRIM(s.RDB$FIELD_NAME) \
FROM RDB$RELATION_CONSTRAINTS rc \
JOIN RDB$INDEX_SEGMENTS s ON s.RDB$INDEX_NAME = rc.RDB$INDEX_NAME \
WHERE rc.RDB$RELATION_NAME = ? AND rc.RDB$CONSTRAINT_TYPE IN ('PRIMARY KEY', 'UNIQUE') \
ORDER BY 1, s.RDB$FIELD_POSITION";

const FOREIGN_KEYS: &str = "\
SELECT TRIM(rc.RDB$CONSTRAINT_NAME), TRIM(uq.RDB$RELATION_NAME), TRIM(fs.RDB$FIELD_NAME), \
TRIM(us.RDB$FIELD_NAME) \
FROM RDB$RELATION_CONSTRAINTS rc \
JOIN RDB$REF_CONSTRAINTS ref ON ref.RDB$CONSTRAINT_NAME = rc.RDB$CONSTRAINT_NAME \
JOIN RDB$RELATION_CONSTRAINTS uq ON uq.RDB$CONSTRAINT_NAME = ref.RDB$CONST_NAME_UQ \
JOIN RDB$INDEX_SEGMENTS fs ON fs.RDB$INDEX_NAME = rc.RDB$INDEX_NAME \
JOIN RDB$INDEX_SEGMENTS us ON us.RDB$INDEX_NAME = uq.RDB$INDEX_NAME \
AND us.RDB$FIELD_POSITION = fs.RDB$FIELD_POSITION \
WHERE rc.RDB$RELATION_NAME = ? AND rc.RDB$CONSTRAINT_TYPE = 'FOREIGN KEY' \
ORDER BY 1, fs.RDB$FIELD_POSITION";

const CHECKS: &str = "\
SELECT TRIM(rc.RDB$CONSTRAINT_NAME), t.RDB$TRIGGER_SOURCE \
FROM RDB$RELATION_CONSTRAINTS rc \
JOIN RDB$CHECK_CONSTRAINTS cc ON cc.RDB$CONSTRAINT_NAME = rc.RDB$CONSTRAINT_NAME \
JOIN RDB$TRIGGERS t ON t.RDB$TRIGGER_NAME = cc.RDB$TRIGGER_NAME AND t.RDB$TRIGGER_TYPE = 1 \
WHERE rc.RDB$RELATION_NAME = ? AND rc.RDB$CONSTRAINT_TYPE = 'CHECK' \
ORDER BY 1";

const INDEXES: &str = "\
SELECT TRIM(i.RDB$INDEX_NAME), COALESCE(i.RDB$UNIQUE_FLAG, 0), COALESCE(i.RDB$INDEX_TYPE, 0), \
TRIM(s.RDB$FIELD_NAME), i.RDB$EXPRESSION_SOURCE, TRIM(rc.RDB$CONSTRAINT_TYPE) \
FROM RDB$INDICES i \
LEFT JOIN RDB$INDEX_SEGMENTS s ON s.RDB$INDEX_NAME = i.RDB$INDEX_NAME \
LEFT JOIN RDB$RELATION_CONSTRAINTS rc ON rc.RDB$INDEX_NAME = i.RDB$INDEX_NAME \
WHERE i.RDB$RELATION_NAME = ? \
ORDER BY 1, s.RDB$FIELD_POSITION";

/// Rows grouped by their first value, in order: a constraint or index and its columns.
fn grouped(rows: &[Vec<SqlType>]) -> Vec<(String, Vec<&Vec<SqlType>>)> {
    let mut groups: Vec<(String, Vec<&Vec<SqlType>>)> = Vec::new();
    for row in rows {
        let key = name(row, 0);
        match groups.last_mut() {
            Some((last, members)) if *last == key => members.push(row),
            _ => groups.push((key, vec![row])),
        }
    }
    groups
}

/// A name as Firebird reads it in SQL: quoted unless it is an upper-case regular name.
pub(crate) fn quote(name: &str) -> String {
    let regular = name.chars().next().is_some_and(|c| c.is_ascii_uppercase())
        && name
            .chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_' || c == '$');
    if regular && !is_reserved(name) {
        name.to_string()
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    }
}

/// Words a column or table named with them must be quoted for: the reserved words Firebird
/// 5's grammar refuses as names that a catalog is likely to hold.
fn is_reserved(word: &str) -> bool {
    const RESERVED: [&str; 40] = [
        "ADD", "ALL", "ALTER", "AND", "AS", "BY", "CASE", "CHECK", "COLUMN", "CREATE", "CROSS",
        "CURRENT", "DATE", "DEFAULT", "DELETE", "DISTINCT", "DROP", "ELSE", "END", "FOR", "FROM",
        "GROUP", "HAVING", "IN", "INDEX", "INSERT", "INTO", "IS", "JOIN", "KEY", "NOT", "NULL",
        "ON", "OR", "ORDER", "SELECT", "TABLE", "TIME", "UPDATE", "WHERE",
    ];
    RESERVED.contains(&word)
}

fn column_list(columns: &[String]) -> String {
    columns
        .iter()
        .map(|c| quote(c))
        .collect::<Vec<_>>()
        .join(", ")
}

pub(crate) fn describe_table(
    session: &mut Session,
    schema: &str,
    table: &str,
) -> Result<TableInfo> {
    let objects = list_objects(session, schema)?;
    let Some(object) = objects.into_iter().find(|o| o.name == table) else {
        return Err(spelaion_driver_api::DriverError::Database {
            code: None,
            message: format!("there is no table or view named {table:?}"),
            detail: None,
            hint: None,
            position: None,
        });
    };
    let columns = columns(session, table)?;
    let params = || vec![table.to_string()];

    let mut primary_key = Vec::new();
    let mut constraints = Vec::new();
    for (constraint, rows) in grouped(&session.query(KEYS, params())?) {
        let kind_word = name(rows[0], 1);
        let cols: Vec<String> = rows.iter().map(|r| name(r, 2)).collect();
        let (kind, word) = if kind_word == "PRIMARY KEY" {
            primary_key.clone_from(&cols);
            (ConstraintKind::PrimaryKey, "PRIMARY KEY")
        } else {
            (ConstraintKind::Unique, "UNIQUE")
        };
        constraints.push(ConstraintInfo {
            name: Some(constraint),
            kind,
            definition: format!("{word} ({})", column_list(&cols)),
            columns: cols,
        });
    }
    for row in session.query(CHECKS, params())? {
        let source = row.get(1).and_then(text).unwrap_or_default();
        constraints.push(ConstraintInfo {
            name: Some(name(&row, 0)),
            kind: ConstraintKind::Check,
            columns: Vec::new(),
            definition: source.trim().to_string(),
        });
    }

    let foreign_keys = grouped(&session.query(FOREIGN_KEYS, params())?)
        .into_iter()
        .map(|(constraint, rows)| ForeignKeyInfo {
            name: constraint,
            referenced_schema: SCHEMA.into(),
            referenced_table: name(rows[0], 1),
            columns: rows.iter().map(|r| name(r, 2)).collect(),
            referenced_columns: rows.iter().map(|r| name(r, 3)).collect(),
        })
        .collect();

    let indexes = grouped(&session.query(INDEXES, params())?)
        .into_iter()
        .map(|(index, rows)| {
            let unique = int(&rows[0][1]) == 1;
            let descending = int(&rows[0][2]) == 1;
            let constraint = rows[0].get(5).and_then(text).unwrap_or_default();
            let target = match rows[0].get(4).and_then(text).filter(|s| !s.is_empty()) {
                Some(expression) => format!("COMPUTED BY {}", expression.trim()),
                None => format!(
                    "({})",
                    column_list(&rows.iter().map(|r| name(r, 3)).collect::<Vec<_>>())
                ),
            };
            IndexInfo {
                definition: format!(
                    "CREATE {}{}INDEX {} ON {} {target}",
                    if unique { "UNIQUE " } else { "" },
                    if descending { "DESCENDING " } else { "" },
                    quote(&index),
                    quote(table),
                ),
                name: index,
                unique,
                primary: constraint == "PRIMARY KEY",
            }
        })
        .collect();

    Ok(TableInfo {
        object,
        columns,
        primary_key,
        indexes,
        foreign_keys,
        constraints,
    })
}

const REFERENCING: &str = "\
SELECT TRIM(rc.RDB$RELATION_NAME), TRIM(rc.RDB$CONSTRAINT_NAME), TRIM(fs.RDB$FIELD_NAME), \
TRIM(us.RDB$FIELD_NAME) \
FROM RDB$RELATION_CONSTRAINTS rc \
JOIN RDB$REF_CONSTRAINTS ref ON ref.RDB$CONSTRAINT_NAME = rc.RDB$CONSTRAINT_NAME \
JOIN RDB$RELATION_CONSTRAINTS uq ON uq.RDB$CONSTRAINT_NAME = ref.RDB$CONST_NAME_UQ \
JOIN RDB$INDEX_SEGMENTS fs ON fs.RDB$INDEX_NAME = rc.RDB$INDEX_NAME \
JOIN RDB$INDEX_SEGMENTS us ON us.RDB$INDEX_NAME = uq.RDB$INDEX_NAME \
AND us.RDB$FIELD_POSITION = fs.RDB$FIELD_POSITION \
WHERE uq.RDB$RELATION_NAME = ? AND rc.RDB$CONSTRAINT_TYPE = 'FOREIGN KEY' \
ORDER BY 2, fs.RDB$FIELD_POSITION";

pub(crate) fn list_referencing_keys(
    session: &mut Session,
    schema: &str,
    table: &str,
) -> Result<Vec<ReferencingKey>> {
    if !ours(schema) {
        return Ok(Vec::new());
    }
    let rows = session.query(REFERENCING, vec![table.to_string()])?;
    let mut keys: Vec<ReferencingKey> = Vec::new();
    for row in &rows {
        let constraint = name(row, 1);
        match keys.last_mut() {
            Some(key) if key.name == constraint => {
                key.columns.push(name(row, 2));
                key.referenced_columns.push(name(row, 3));
            }
            _ => keys.push(ReferencingKey {
                schema: SCHEMA.into(),
                table: name(row, 0),
                name: constraint,
                columns: vec![name(row, 2)],
                referenced_columns: vec![name(row, 3)],
            }),
        }
    }
    Ok(keys)
}

const ALL_COLUMNS: &str = "\
SELECT TRIM(rf.RDB$RELATION_NAME), TRIM(rf.RDB$FIELD_NAME), f.RDB$FIELD_TYPE, \
COALESCE(f.RDB$FIELD_SUB_TYPE, 0), f.RDB$FIELD_LENGTH, COALESCE(f.RDB$FIELD_SCALE, 0), \
COALESCE(f.RDB$FIELD_PRECISION, 0), f.RDB$CHARACTER_LENGTH, COALESCE(f.RDB$CHARACTER_SET_ID, 0) \
FROM RDB$RELATION_FIELDS rf \
JOIN RDB$FIELDS f ON f.RDB$FIELD_NAME = rf.RDB$FIELD_SOURCE \
JOIN RDB$RELATIONS r ON r.RDB$RELATION_NAME = rf.RDB$RELATION_NAME \
WHERE COALESCE(r.RDB$SYSTEM_FLAG, 0) = 0 \
ORDER BY 1, rf.RDB$FIELD_POSITION";

pub(crate) fn list_columns(session: &mut Session, schema: &str) -> Result<Vec<SchemaColumn>> {
    if !ours(schema) {
        return Ok(Vec::new());
    }
    Ok(session
        .query(ALL_COLUMNS, Vec::new())?
        .iter()
        .map(|row| SchemaColumn {
            table: name(row, 0),
            name: name(row, 1),
            native_type: catalog_type(
                int(&row[2]),
                int(&row[3]),
                int(&row[4]),
                int(&row[5]),
                int(&row[6]),
                match &row[7] {
                    SqlType::Null => None,
                    v => Some(int(v)),
                },
                int(&row[8]),
            ),
        })
        .collect())
}

/// What a database holds besides its relations: procedures and functions outside packages,
/// sequences, triggers (their table as detail) and domains.
const SCHEMA_OBJECTS: &str = "\
SELECT 'procedure', TRIM(RDB$PROCEDURE_NAME), CAST(NULL AS VARCHAR(63)), RDB$DESCRIPTION \
FROM RDB$PROCEDURES WHERE COALESCE(RDB$SYSTEM_FLAG, 0) = 0 AND RDB$PACKAGE_NAME IS NULL \
UNION ALL \
SELECT 'function', TRIM(RDB$FUNCTION_NAME), NULL, RDB$DESCRIPTION \
FROM RDB$FUNCTIONS WHERE COALESCE(RDB$SYSTEM_FLAG, 0) = 0 AND RDB$PACKAGE_NAME IS NULL \
UNION ALL \
SELECT 'sequence', TRIM(RDB$GENERATOR_NAME), NULL, RDB$DESCRIPTION \
FROM RDB$GENERATORS WHERE COALESCE(RDB$SYSTEM_FLAG, 0) = 0 \
UNION ALL \
SELECT 'trigger', TRIM(RDB$TRIGGER_NAME), TRIM(RDB$RELATION_NAME), RDB$DESCRIPTION \
FROM RDB$TRIGGERS WHERE COALESCE(RDB$SYSTEM_FLAG, 0) = 0 \
UNION ALL \
SELECT 'domain', TRIM(RDB$FIELD_NAME), NULL, RDB$DESCRIPTION \
FROM RDB$FIELDS WHERE COALESCE(RDB$SYSTEM_FLAG, 0) = 0 AND RDB$FIELD_NAME NOT STARTING WITH 'RDB$'";

pub(crate) fn list_schema_objects(
    session: &mut Session,
    schema: &str,
) -> Result<Vec<SchemaObject>> {
    if !ours(schema) {
        return Ok(Vec::new());
    }
    let mut objects = Vec::new();
    for row in session.query(SCHEMA_OBJECTS, Vec::new())? {
        let kind = match name(&row, 0).as_str() {
            "procedure" => SchemaObjectKind::Procedure,
            "function" => SchemaObjectKind::Function,
            "sequence" => SchemaObjectKind::Sequence,
            "trigger" => SchemaObjectKind::Trigger,
            _ => SchemaObjectKind::Domain,
        };
        objects.push(SchemaObject {
            schema: SCHEMA.into(),
            name: name(&row, 1),
            kind,
            detail: row.get(2).and_then(text).filter(|d| !d.is_empty()),
            comment: row.get(3).and_then(text).filter(|c| !c.is_empty()),
        });
    }
    objects.sort_by(|a, b| (a.kind as u8, &a.name).cmp(&(b.kind as u8, &b.name)));
    Ok(objects)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_types_are_written_as_firebird_writes_them() {
        assert_eq!(catalog_type(8, 0, 4, 0, 0, None, 0), "INTEGER");
        assert_eq!(catalog_type(16, 1, 8, -2, 18, None, 0), "NUMERIC(18,2)");
        assert_eq!(catalog_type(8, 2, 4, -3, 0, None, 0), "DECIMAL(9,3)");
        assert_eq!(catalog_type(26, 1, 16, -4, 38, None, 0), "NUMERIC(38,4)");
        assert_eq!(catalog_type(37, 0, 320, 0, 0, Some(80), 4), "VARCHAR(80)");
        assert_eq!(
            catalog_type(14, 0, 16, 0, 0, Some(16), 1),
            "CHAR(16) CHARACTER SET OCTETS"
        );
        assert_eq!(catalog_type(261, 1, 8, 0, 0, None, 4), "BLOB SUB_TYPE TEXT");
        assert_eq!(
            catalog_type(29, 0, 12, 0, 0, None, 0),
            "TIMESTAMP WITH TIME ZONE"
        );
        assert_eq!(catalog_type(25, 0, 16, 0, 34, None, 0), "DECFLOAT(34)");
    }

    #[test]
    fn names_are_quoted_where_firebird_needs_it() {
        assert_eq!(quote("CUSTOMERS"), "CUSTOMERS");
        assert_eq!(quote("RDB$X1"), "RDB$X1");
        assert_eq!(quote("Customers"), "\"Customers\"");
        assert_eq!(quote("ORDER"), "\"ORDER\"");
        assert_eq!(quote("a \"b\""), "\"a \"\"b\"\"\"");
        assert_eq!(quote("1ST"), "\"1ST\"");
    }
}
