//! Firebird's types as SpelaionDB's logical types, and rows of rsfbclient values as Arrow
//! batches.
//!
//! Each column's logical type is decided from what the server described (the patched
//! client keeps it: `vendor/rsfbclient-rust/PATCHED.md`, 1), before any row is read, so a
//! result's schema never depends on its values. **Nothing is rounded or dropped**:
//!
//! - `SMALLINT`, `INTEGER` and `BIGINT` are integers; `INT128` is an exact decimal (it does
//!   not fit in 64 bits).
//! - `NUMERIC` and `DECIMAL`, of every width, are exact decimals in the server's own text.
//! - `FLOAT` and `DOUBLE PRECISION` are floats. `DECFLOAT` is the server's text, as a native
//!   value: it has `NaN`, infinities and exponents that a decimal does not.
//! - `DATE`, `TIME` and `TIMESTAMP` are dates, times and timestamps, to Firebird's tenth of a
//!   millisecond. The types with a time zone are the server's text, zone included (`… Europe/
//!   Madrid`), as native values: the zone is part of the value and is kept.
//! - `CHAR`, `VARCHAR` and text blobs are text; `CHAR` keeps its padding. `OCTETS` text and
//!   every other blob are bytes. `BOOLEAN` is a boolean.

use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryBuilder, BooleanBuilder, Date32Builder, Float64Builder, Int64Builder,
    RecordBatch, StringBuilder, Time64MicrosecondBuilder, TimestampMicrosecondBuilder,
};
use chrono::{NaiveDate, NaiveDateTime, NaiveTime, Timelike};
use rsfbclient_core::{Column, SqlType, ibase};
use rsfbclient_rust::{
    SQL_DEC16, SQL_DEC34, SQL_TIME_TZ, SQL_TIME_TZ_EX, SQL_TIMESTAMP_TZ, SQL_TIMESTAMP_TZ_EX,
    XSqlVar,
};
use spelaion_driver_api::{
    ColumnMeta, ColumnOrigin, DriverError, LogicalType, Result, ResultSchema,
};

/// How one column's values are read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Reader {
    Integer,
    /// An exact number: the server's text, or an `INT128` written out.
    Decimal,
    Float,
    Text,
    Bytes,
    Date,
    Time,
    Timestamp,
    Boolean,
    /// The server's text, shown as it is: `DECFLOAT` and the zoned types.
    Native,
}

impl Reader {
    fn logical(self) -> LogicalType {
        match self {
            Reader::Integer => LogicalType::Int,
            Reader::Decimal => LogicalType::Decimal,
            Reader::Float => LogicalType::Float,
            Reader::Text => LogicalType::Text,
            Reader::Bytes => LogicalType::Bytes,
            Reader::Date => LogicalType::Date,
            Reader::Time => LogicalType::Time,
            Reader::Timestamp => LogicalType::Timestamp,
            Reader::Boolean => LogicalType::Bool,
            Reader::Native => LogicalType::Native,
        }
    }
}

/// The character sets whose characters take more than one byte, by id: how a text column's
/// length in bytes becomes its declared length in characters.
fn bytes_per_char(charset: i16) -> i16 {
    match charset & 0xff {
        // UNICODE_FSS
        3 => 3,
        // UTF8
        4 => 4,
        // SJIS_0208, EUCJ_0208, KSC_5601, BIG_5, GB_2312, GBK, CP943C, GB18030
        5 | 6 | 44 | 56 | 57 | 67 | 68 | 69 => 2,
        _ => 1,
    }
}

/// The precision a scaled number's storage allows: what `NUMERIC(p,s)` was declared as, at
/// most. The server does not send `p` itself.
fn precision_of(storage: u32) -> u32 {
    match storage {
        ibase::SQL_SHORT => 4,
        ibase::SQL_LONG => 9,
        ibase::SQL_INT64 => 18,
        _ => 38,
    }
}

/// The reader and the type as Firebird writes it, from what the server described.
pub(crate) fn describe(var: &XSqlVar) -> Result<(Reader, String)> {
    let scale = -i32::from(var.described_scale);
    let numeric = |storage: u32| {
        let word = if var.described_subtype == 2 {
            "DECIMAL"
        } else {
            "NUMERIC"
        };
        format!("{word}({},{scale})", precision_of(storage))
    };
    Ok(match var.described_type {
        ibase::SQL_SHORT | ibase::SQL_LONG | ibase::SQL_INT64 | ibase::SQL_INT128
            if var.described_scale != 0 || var.described_subtype != 0 =>
        {
            (Reader::Decimal, numeric(var.described_type))
        }
        ibase::SQL_SHORT => (Reader::Integer, "SMALLINT".into()),
        ibase::SQL_LONG => (Reader::Integer, "INTEGER".into()),
        ibase::SQL_INT64 => (Reader::Integer, "BIGINT".into()),
        ibase::SQL_INT128 => (Reader::Decimal, "INT128".into()),
        ibase::SQL_FLOAT => (Reader::Float, "FLOAT".into()),
        ibase::SQL_DOUBLE | ibase::SQL_D_FLOAT => (Reader::Float, "DOUBLE PRECISION".into()),
        SQL_DEC16 => (Reader::Native, "DECFLOAT(16)".into()),
        SQL_DEC34 => (Reader::Native, "DECFLOAT(34)".into()),
        ibase::SQL_TYPE_DATE => (Reader::Date, "DATE".into()),
        ibase::SQL_TYPE_TIME => (Reader::Time, "TIME".into()),
        ibase::SQL_TIMESTAMP => (Reader::Timestamp, "TIMESTAMP".into()),
        SQL_TIME_TZ | SQL_TIME_TZ_EX => (Reader::Native, "TIME WITH TIME ZONE".into()),
        SQL_TIMESTAMP_TZ | SQL_TIMESTAMP_TZ_EX => {
            (Reader::Native, "TIMESTAMP WITH TIME ZONE".into())
        }
        ibase::SQL_BOOLEAN => (Reader::Boolean, "BOOLEAN".into()),
        ibase::SQL_TEXT | ibase::SQL_VARYING => {
            let word = if var.described_type == ibase::SQL_TEXT {
                "CHAR"
            } else {
                "VARCHAR"
            };
            let length = var.described_length / bytes_per_char(var.described_subtype);
            if var.is_octets() {
                (
                    Reader::Bytes,
                    format!("{word}({length}) CHARACTER SET OCTETS"),
                )
            } else {
                (Reader::Text, format!("{word}({length})"))
            }
        }
        ibase::SQL_BLOB if var.described_subtype == 1 => {
            (Reader::Text, "BLOB SUB_TYPE TEXT".into())
        }
        ibase::SQL_BLOB if var.described_subtype == 0 => {
            (Reader::Bytes, "BLOB SUB_TYPE BINARY".into())
        }
        ibase::SQL_BLOB => (
            Reader::Bytes,
            format!("BLOB SUB_TYPE {}", var.described_subtype),
        ),
        other => {
            return Err(DriverError::Decode {
                type_name: other.to_string(),
                message: format!(
                    "column {:?} has a type SpelaionDB cannot show yet (Firebird type {other}); select it as text, for example with CAST(… AS VARCHAR(100))",
                    &*var.alias_name
                ),
            });
        }
    })
}

/// The result's schema and each column's reader.
pub(crate) fn schema(columns: &[XSqlVar]) -> Result<(Arc<ResultSchema>, Vec<Reader>)> {
    let mut metas = Vec::with_capacity(columns.len());
    let mut readers = Vec::with_capacity(columns.len());
    for var in columns {
        let (reader, native_type) = describe(var)?;
        let name = if var.alias_name.is_empty() {
            var.field_name.clone()
        } else {
            var.alias_name.to_string()
        };
        // The table column it reads (ADR-052): Firebird says it for a column, not for an
        // expression.
        let origin =
            (!var.relation_name.is_empty() && !var.field_name.is_empty()).then(|| ColumnOrigin {
                table: var.relation_name.clone(),
                column: var.field_name.clone(),
            });
        metas.push(ColumnMeta {
            name,
            logical: reader.logical(),
            native_type,
            native_id: Some(var.described_type),
            origin,
        });
        readers.push(reader);
    }
    Ok((Arc::new(ResultSchema::new(metas)), readers))
}

/// One column being filled.
enum Builder {
    Int(Int64Builder),
    Float(Float64Builder),
    Text(StringBuilder),
    Bytes(BinaryBuilder),
    Date(Date32Builder),
    Time(Time64MicrosecondBuilder),
    Timestamp(TimestampMicrosecondBuilder),
    Bool(BooleanBuilder),
}

/// Rows read into Arrow columns, a batch at a time.
pub(crate) struct Batch {
    schema: Arc<ResultSchema>,
    readers: Vec<Reader>,
    builders: Vec<Builder>,
    rows: usize,
}

impl Batch {
    pub(crate) fn new(schema: Arc<ResultSchema>, readers: Vec<Reader>) -> Self {
        let builders = readers.iter().map(|r| builder(*r)).collect();
        Self {
            schema,
            readers,
            builders,
            rows: 0,
        }
    }

    pub(crate) fn rows(&self) -> usize {
        self.rows
    }

    pub(crate) fn push(&mut self, row: Vec<Column>) -> Result<()> {
        if row.len() != self.readers.len() {
            return Err(DriverError::Other(format!(
                "the server sent {} values for {} columns",
                row.len(),
                self.readers.len()
            )));
        }
        for (i, ((reader, builder), column)) in self
            .readers
            .iter()
            .zip(&mut self.builders)
            .zip(row)
            .enumerate()
        {
            append(*reader, builder, column.value).map_err(|message| DriverError::Decode {
                type_name: self.schema.columns[i].native_type.clone(),
                message: format!("column {:?}: {message}", self.schema.columns[i].name),
            })?;
        }
        self.rows += 1;
        Ok(())
    }

    /// The rows read so far as one batch; the builders start again empty.
    pub(crate) fn take(&mut self) -> Result<RecordBatch> {
        let arrays: Vec<ArrayRef> = self
            .builders
            .iter_mut()
            .map(|b| -> ArrayRef {
                match b {
                    Builder::Int(b) => Arc::new(b.finish()),
                    Builder::Float(b) => Arc::new(b.finish()),
                    Builder::Text(b) => Arc::new(b.finish()),
                    Builder::Bytes(b) => Arc::new(b.finish()),
                    Builder::Date(b) => Arc::new(b.finish()),
                    Builder::Time(b) => Arc::new(b.finish()),
                    Builder::Timestamp(b) => Arc::new(b.finish()),
                    Builder::Bool(b) => Arc::new(b.finish()),
                }
            })
            .collect();
        self.rows = 0;
        RecordBatch::try_new(self.schema.arrow.clone(), arrays)
            .map_err(|e| DriverError::Other(format!("building a batch: {e}")))
    }
}

fn builder(reader: Reader) -> Builder {
    match reader {
        Reader::Integer => Builder::Int(Int64Builder::new()),
        Reader::Float => Builder::Float(Float64Builder::new()),
        Reader::Decimal | Reader::Text | Reader::Native => Builder::Text(StringBuilder::new()),
        Reader::Bytes => Builder::Bytes(BinaryBuilder::new()),
        Reader::Date => Builder::Date(Date32Builder::new()),
        Reader::Time => Builder::Time(Time64MicrosecondBuilder::new()),
        Reader::Timestamp => Builder::Timestamp(TimestampMicrosecondBuilder::new()),
        Reader::Boolean => Builder::Bool(BooleanBuilder::new()),
    }
}

/// What a value is when it is not what its column's type says: never shown as something else.
fn unexpected(value: &SqlType) -> String {
    let kind = match value {
        SqlType::Text(_) => "text",
        SqlType::Integer(_) => "an integer",
        SqlType::Int128(_) => "a 128-bit integer",
        SqlType::Floating(_) => "a float",
        SqlType::Timestamp(_) => "a timestamp",
        SqlType::Binary(_) => "bytes",
        SqlType::Boolean(_) => "a boolean",
        SqlType::Null => "null",
    };
    format!("the server sent {kind}")
}

fn append(
    reader: Reader,
    builder: &mut Builder,
    value: SqlType,
) -> std::result::Result<(), String> {
    if matches!(value, SqlType::Null) {
        match builder {
            Builder::Int(b) => b.append_null(),
            Builder::Float(b) => b.append_null(),
            Builder::Text(b) => b.append_null(),
            Builder::Bytes(b) => b.append_null(),
            Builder::Date(b) => b.append_null(),
            Builder::Time(b) => b.append_null(),
            Builder::Timestamp(b) => b.append_null(),
            Builder::Bool(b) => b.append_null(),
        }
        return Ok(());
    }
    match (reader, builder, value) {
        (Reader::Integer, Builder::Int(b), SqlType::Integer(i)) => b.append_value(i),
        (Reader::Decimal, Builder::Text(b), SqlType::Int128(i)) => b.append_value(i.to_string()),
        (Reader::Decimal, Builder::Text(b), SqlType::Text(t)) => b.append_value(t.trim()),
        (Reader::Native, Builder::Text(b), SqlType::Text(t)) => b.append_value(t.trim()),
        (Reader::Float, Builder::Float(b), SqlType::Floating(f)) => b.append_value(f),
        (Reader::Text, Builder::Text(b), SqlType::Text(t)) => b.append_value(t),
        (Reader::Bytes, Builder::Bytes(b), SqlType::Binary(bytes)) => b.append_value(bytes),
        (Reader::Date, Builder::Date(b), SqlType::Text(t)) => b.append_value(date(t.trim())?),
        (Reader::Time, Builder::Time(b), SqlType::Text(t)) => b.append_value(time(t.trim())?),
        (Reader::Timestamp, Builder::Timestamp(b), SqlType::Timestamp(ts)) => {
            b.append_value(micros(ts))
        }
        (Reader::Boolean, Builder::Bool(b), SqlType::Boolean(v)) => b.append_value(v),
        (_, _, other) => return Err(unexpected(&other)),
    }
    Ok(())
}

/// Days since 1970-01-01 of the server's `YYYY-MM-DD`.
fn date(text: &str) -> std::result::Result<i32, String> {
    let day = NaiveDate::parse_from_str(text, "%Y-%m-%d")
        .map_err(|e| format!("the server's date {text:?} could not be read: {e}"))?;
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).expect("a valid date");
    i32::try_from(day.signed_duration_since(epoch).num_days())
        .map_err(|_| format!("the date {text:?} is out of range"))
}

/// Microseconds since midnight of the server's `HH:MM:SS.ffff`.
fn time(text: &str) -> std::result::Result<i64, String> {
    let time = NaiveTime::parse_from_str(text, "%H:%M:%S%.f")
        .map_err(|e| format!("the server's time {text:?} could not be read: {e}"))?;
    Ok(i64::from(time.num_seconds_from_midnight()) * 1_000_000
        + i64::from(time.nanosecond() / 1_000))
}

/// Microseconds since 1970-01-01, without a time zone.
fn micros(ts: NaiveDateTime) -> i64 {
    ts.and_utc().timestamp_micros()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn described(sqltype: u32, subtype: i16, scale: i16, length: i16) -> XSqlVar {
        XSqlVar {
            described_type: sqltype,
            described_subtype: subtype,
            described_scale: scale,
            described_length: length,
            ..Default::default()
        }
    }

    #[test]
    fn scaled_numbers_are_decimals_whatever_their_storage() {
        for (storage, precision) in [
            (ibase::SQL_SHORT, 4),
            (ibase::SQL_LONG, 9),
            (ibase::SQL_INT64, 18),
            (ibase::SQL_INT128, 38),
        ] {
            let (reader, name) = describe(&described(storage, 1, -2, 8)).unwrap();
            assert_eq!(reader, Reader::Decimal);
            assert_eq!(name, format!("NUMERIC({precision},2)"));
        }
        let (_, name) = describe(&described(ibase::SQL_INT64, 2, -4, 8)).unwrap();
        assert_eq!(name, "DECIMAL(18,4)");
        // A DECIMAL(9,0) is still a decimal: its sub type says so.
        let (reader, name) = describe(&described(ibase::SQL_LONG, 2, 0, 4)).unwrap();
        assert_eq!((reader, name.as_str()), (Reader::Decimal, "DECIMAL(9,0)"));
        assert_eq!(
            describe(&described(ibase::SQL_INT128, 0, 0, 16)).unwrap(),
            (Reader::Decimal, "INT128".into())
        );
        assert_eq!(
            describe(&described(ibase::SQL_INT64, 0, 0, 8)).unwrap(),
            (Reader::Integer, "BIGINT".into())
        );
    }

    #[test]
    fn text_lengths_are_in_characters_and_octets_are_bytes() {
        assert_eq!(
            describe(&described(ibase::SQL_VARYING, 4, 0, 80)).unwrap(),
            (Reader::Text, "VARCHAR(20)".into())
        );
        let mut octets = described(ibase::SQL_TEXT, 1, 0, 16);
        octets.sqlsubtype = 1;
        assert_eq!(
            describe(&octets).unwrap(),
            (Reader::Bytes, "CHAR(16) CHARACTER SET OCTETS".into())
        );
    }

    #[test]
    fn the_servers_dates_and_times_are_read_exactly() {
        assert_eq!(date("1970-01-02"), Ok(1));
        assert_eq!(date("1969-12-31"), Ok(-1));
        assert_eq!(date("0001-01-01"), Ok(-719_162));
        assert_eq!(time("00:00:00.0001"), Ok(100));
        assert_eq!(time("23:59:59.9999"), Ok(86_399_999_900));
        assert!(date("yesterday").is_err());
    }
}
