//! Structs and functions to parse and send data about the sql parameters and columns

#![allow(non_upper_case_globals)]

use crate::util::*;
use bytes::{BufMut, Bytes, BytesMut};
use rsfbclient_core::{ibase, FbError, StmtType};
use std::{convert::TryFrom, mem, sync::Arc};

use crate::consts;

/// Data to return about a statement
pub const XSQLDA_DESCRIBE_VARS: [u8; 17] = [
    ibase::isc_info_sql_stmt_type as u8, // Statement type: StmtType
    ibase::isc_info_sql_bind as u8,      // Select params
    ibase::isc_info_sql_describe_vars as u8, // Param count
    ibase::isc_info_sql_describe_end as u8, // End of param data
    ibase::isc_info_sql_select as u8,    // Select columns
    ibase::isc_info_sql_describe_vars as u8, // Column count
    ibase::isc_info_sql_sqlda_seq as u8, // Column index
    ibase::isc_info_sql_type as u8,      // Sql Type code
    ibase::isc_info_sql_sub_type as u8,  // Blob subtype
    ibase::isc_info_sql_scale as u8,     // Decimal / Numeric scale
    ibase::isc_info_sql_length as u8,    // Data length
    ibase::isc_info_sql_null_ind as u8,  // Null indicator (0 or -1)
    ibase::isc_info_sql_field as u8,     //
    ibase::isc_info_sql_relation as u8,  //
    ibase::isc_info_sql_owner as u8,     //
    ibase::isc_info_sql_alias as u8,     // Column alias
    ibase::isc_info_sql_describe_end as u8, // End of column data
];

#[derive(Debug, Default)]
/// Sql query column information
pub struct XSqlVar {
    /// Sql type code
    pub sqltype: i16,

    /// Scale: indicates that the real value is `data * 10.pow(scale)`
    pub scale: i16,

    /// Blob subtype code
    pub sqlsubtype: i16,

    /// Length of the column data
    pub data_length: i16,

    /// Null indicator
    pub null_ind: bool,

    pub field_name: String,

    pub relation_name: String,

    pub owner_name: String,

    /// Column alias. `Arc<str>` (built once here at describe) so cloning it into
    /// every row's `Column` during fetch is a refcount bump, not an allocation.
    pub alias_name: Arc<str>,

    /// Patched for SpelaionDB (PATCHED.md, 1): the type the server described, before
    /// [`XSqlVar::coerce`] chose what it is sent as. Without the nullable bit.
    pub described_type: u32,

    /// Patched for SpelaionDB (PATCHED.md, 1): the described sub type (the character set
    /// of a text column, NUMERIC or DECIMAL, a blob's sub type).
    pub described_subtype: i16,

    /// Patched for SpelaionDB (PATCHED.md, 1): the described scale.
    pub described_scale: i16,

    /// Patched for SpelaionDB (PATCHED.md, 1): the described length, in bytes.
    pub described_length: i16,
}

/// Firebird 4's types, as `sqlda_pub.h` numbers them. Patched for SpelaionDB (PATCHED.md, 1).
pub const SQL_TIMESTAMP_TZ_EX: u32 = 32748;
pub const SQL_TIME_TZ_EX: u32 = 32750;
pub const SQL_TIMESTAMP_TZ: u32 = 32754;
pub const SQL_TIME_TZ: u32 = 32756;
pub const SQL_DEC16: u32 = 32760;
pub const SQL_DEC34: u32 = 32762;

/// The character set `OCTETS`: bytes, not text. Patched for SpelaionDB (PATCHED.md, 3).
pub const CS_OCTETS: i16 = 1;

impl XSqlVar {
    /// Patched for SpelaionDB (PATCHED.md, 3): a text column of the character set
    /// `OCTETS`, whose values are bytes and are never decoded as text.
    pub fn is_octets(&self) -> bool {
        matches!(self.described_type, ibase::SQL_TEXT | ibase::SQL_VARYING)
            && self.described_subtype & 0xff == CS_OCTETS
    }

    /// Patched for SpelaionDB (PATCHED.md, 1): asks the server for its own text of the
    /// value, in at most `len` bytes.
    fn as_text(&mut self, len: i16) {
        self.data_length = len;
        self.scale = 0;
        self.sqlsubtype = 0;
        self.sqltype = ibase::SQL_VARYING as i16 + 1;
    }

    /// Coerces the data types of this XSqlVar as necessary
    ///
    /// Patched for SpelaionDB (PATCHED.md, 1): a value that has no exact form here is asked
    /// for as the server's own text, never converted to a double: NUMERIC and DECIMAL,
    /// DECFLOAT, DATE, TIME and the types with a time zone. What was described is kept in
    /// the `described_*` fields.
    pub fn coerce(&mut self) -> Result<(), FbError> {
        // Remove nullable type indicator
        let sqltype = self.sqltype & (!1);
        let sqlsubtype = self.sqlsubtype;

        self.described_type = sqltype as u16 as u32;
        self.described_subtype = self.sqlsubtype;
        self.described_scale = self.scale;
        self.described_length = self.data_length;

        // var.null_ind = 1;

        match sqltype as u16 as u32 {
            ibase::SQL_TEXT | ibase::SQL_VARYING => {
                self.sqltype = ibase::SQL_VARYING as i16 + 1;
            }

            ibase::SQL_INT128 if sqlsubtype == 0 && self.scale == 0 => {
                self.data_length = mem::size_of::<i128>() as i16;
                self.sqltype = ibase::SQL_INT128 as i16 + 1;
            }

            // NUMERIC and DECIMAL: 38 digits, a sign and a point at most.
            ibase::SQL_INT128 => self.as_text(64),

            ibase::SQL_SHORT | ibase::SQL_LONG | ibase::SQL_INT64 => {
                if self.scale == 0 {
                    self.data_length = mem::size_of::<i64>() as i16;
                    self.sqltype = ibase::SQL_INT64 as i16 + 1;
                } else {
                    // NUMERIC and DECIMAL: 18 digits, a sign and a point at most.
                    self.as_text(64);
                }
            }

            ibase::SQL_FLOAT | ibase::SQL_DOUBLE => {
                self.data_length = mem::size_of::<i64>() as i16;

                self.sqltype = ibase::SQL_DOUBLE as i16 + 1;
            }

            ibase::SQL_TIMESTAMP => {
                self.data_length = mem::size_of::<ibase::ISC_TIMESTAMP>() as i16;

                self.sqltype = ibase::SQL_TIMESTAMP as i16 + 1;
            }

            // `2024-01-31` and `23:59:59.9999`.
            ibase::SQL_TYPE_DATE | ibase::SQL_TYPE_TIME => self.as_text(32),

            // 34 digits, an exponent, `NaN`, `-Infinity`…
            SQL_DEC16 | SQL_DEC34 => self.as_text(64),

            // The time, then the zone's name (`America/Argentina/ComodRivadavia`) or offset.
            SQL_TIMESTAMP_TZ | SQL_TIMESTAMP_TZ_EX | SQL_TIME_TZ | SQL_TIME_TZ_EX => {
                self.as_text(128)
            }

            // Every sub type: 1 is text, every other one is bytes (PATCHED.md, 2).
            ibase::SQL_BLOB => {
                self.sqltype = ibase::SQL_BLOB as i16 + 1;
            }

            ibase::SQL_BOOLEAN => {
                self.sqltype = ibase::SQL_BOOLEAN as i16 + 1;
            }

            sqltype => {
                return Err(format!("Unsupported column type ({})", sqltype).into());
            }
        }

        Ok(())
    }
}

/// Convert the xsqlda to blr (binary representation)
pub fn xsqlda_to_blr(xsqlda: &[XSqlVar]) -> Result<Bytes, FbError> {
    let mut blr = BytesMut::with_capacity(256);
    blr.put_slice(&[
        consts::blr::VERSION5,
        consts::blr::BEGIN,
        consts::blr::MESSAGE,
        0, // Message index
    ]);
    // Message length, * 2 as there is 1 msg for the param type and another for the nullind
    blr.put_u16_le(xsqlda.len() as u16 * 2);

    for var in xsqlda {
        // Remove nullable type indicator
        let sqltype = var.sqltype as u32 & (!1);

        match sqltype as u32 {
            ibase::SQL_VARYING => {
                blr.put_u8(consts::blr::VARYING);
                blr.put_i16_le(var.data_length);
            }

            ibase::SQL_INT64 => blr.put_slice(&[
                consts::blr::INT64,
                0, // Scale
            ]),

            ibase::SQL_INT128 => blr.put_slice(&[consts::blr::INT128, var.scale as u8]),

            ibase::SQL_DOUBLE => blr.put_u8(consts::blr::DOUBLE),

            ibase::SQL_TIMESTAMP => blr.put_u8(consts::blr::TIMESTAMP),

            ibase::SQL_BLOB => blr.put_slice(&[consts::blr::QUAD, var.sqlsubtype as u8]),

            ibase::SQL_BOOLEAN => blr.put_u8(consts::blr::BOOL),

            sqltype => {
                return Err(format!("Conversion from sql type {} not implemented", sqltype).into());
            }
        }
        // Nullind
        blr.put_slice(&[consts::blr::SHORT, 0]);
    }

    blr.put_slice(&[consts::blr::END, consts::blr::EOC]);

    Ok(blr.freeze())
}

/// Data returned for a prepare statement
pub struct PrepareInfo {
    pub stmt_type: StmtType,
    pub param_count: usize,
    pub truncated: bool,
}

/// Parses the data from the `PrepareStatement` response.
///
/// XSqlDa data format: u8 type + optional data preceded by a u16 length.
/// Returns the statement type, xsqlda and an indicator if the data was truncated (xsqlda not entirely filled)
pub fn parse_xsqlda(resp: &mut Bytes, xsqlda: &mut Vec<XSqlVar>) -> Result<PrepareInfo, FbError> {
    // Asserts that the first 7 bytes are the statement type information
    if resp.remaining() < 7 || resp[..3] != [ibase::isc_info_sql_stmt_type as u8, 0x04, 0x00] {
        return err_invalid_xsqlda();
    }
    resp.advance(3)?;

    let stmt_type =
        StmtType::try_from(resp.get_u32_le()? as u8).map_err(|e| FbError::Other(e.to_string()))?;

    // Asserts that the next 8 bytes are the start of the parameters data
    if resp.remaining() < 8
        || resp[..2]
            != [
                ibase::isc_info_sql_bind as u8,          // Start of param data
                ibase::isc_info_sql_describe_vars as u8, // Param count
            ]
    {
        return err_invalid_xsqlda();
    }
    resp.advance(2)?;
    // Parameter count

    // Assume 0x04 0x00
    resp.advance(2)?;

    let param_count = resp.get_u32_le()? as usize;

    while resp.remaining() > 0 && resp[0] == ibase::isc_info_sql_describe_end as u8 {
        // Indicates the end of param data, skip it as it appears only once. has one for each param
        resp.advance(1)?;
    }

    // Asserts that the next 8 bytes are the start of the columns data
    if resp.remaining() < 8
        || resp[..2]
            != [
                ibase::isc_info_sql_select as u8,        // Start of column data
                ibase::isc_info_sql_describe_vars as u8, // Column count
            ]
    {
        return err_invalid_xsqlda();
    }
    resp.advance(2)?;
    // Column count

    // Assume 0x04 0x00
    resp.advance(2)?;

    let col_len = resp.get_u32_le()? as usize;
    if col_len > 1024 {
        // Absurd quantity of rows, so must be an error (or else could panic trying to allocate too much RAM)
        return err_invalid_xsqlda();
    }
    if xsqlda.is_empty() {
        xsqlda.reserve(col_len);
    }

    let truncated = parse_select_items(resp, xsqlda)?;

    Ok(PrepareInfo {
        stmt_type,
        param_count,
        truncated,
    })
}

/// Fill the xsqlda with data from the cursor, return `true` if the data was truncated (needs more data to fill the xsqlda)
pub fn parse_select_items(resp: &mut Bytes, xsqlda: &mut Vec<XSqlVar>) -> Result<bool, FbError> {
    if resp.remaining() == 0 {
        return Ok(false);
    }

    let mut col_index = 0;

    let truncated = loop {
        // Get item code
        match resp.get_u8()? as u32 {
            // Column index
            ibase::isc_info_sql_sqlda_seq => {
                // Assume 0x04 0x00
                resp.advance(2)?;

                let col = resp.get_u32_le()?;
                if col == 0 {
                    // Index received starts on 1
                    return err_invalid_xsqlda();
                }
                col_index = col as usize - 1;

                if col_index >= xsqlda.len() {
                    xsqlda.push(Default::default());
                    // Must be the same
                    #[cfg(not(feature = "fuzz_testing"))]
                    debug_assert_eq!(xsqlda.len() - 1, col_index);
                }
            }

            ibase::isc_info_sql_type => {
                // Assume 0x04 0x00
                resp.advance(2)?;

                if let Some(var) = xsqlda.get_mut(col_index) {
                    var.sqltype = resp.get_i32_le()? as i16;
                } else {
                    return err_invalid_xsqlda();
                }
            }

            ibase::isc_info_sql_sub_type => {
                // Assume 0x04 0x00
                resp.advance(2)?;

                if let Some(var) = xsqlda.get_mut(col_index) {
                    var.sqlsubtype = resp.get_i32_le()? as i16;
                } else {
                    return err_invalid_xsqlda();
                }
            }

            ibase::isc_info_sql_scale => {
                // Assume 0x04 0x00
                resp.advance(2)?;

                if let Some(var) = xsqlda.get_mut(col_index) {
                    var.scale = resp.get_i32_le()? as i16;
                } else {
                    return err_invalid_xsqlda();
                }
            }

            ibase::isc_info_sql_length => {
                // Assume 0x04 0x00
                resp.advance(2)?;

                if let Some(var) = xsqlda.get_mut(col_index) {
                    var.data_length = resp.get_i32_le()? as i16;
                } else {
                    return err_invalid_xsqlda();
                }
            }

            ibase::isc_info_sql_null_ind => {
                // Assume 0x04 0x00
                resp.advance(2)?;

                if let Some(var) = xsqlda.get_mut(col_index) {
                    var.null_ind = resp.get_i32_le()? != 0;
                } else {
                    return err_invalid_xsqlda();
                }
            }

            ibase::isc_info_sql_field => {
                let len = resp.get_u16_le()? as usize;

                let mut buff = vec![0; len];
                resp.copy_to_slice(&mut buff)?;

                if let Some(var) = xsqlda.get_mut(col_index) {
                    var.field_name = String::from_utf8(buff).unwrap_or_default();
                } else {
                    return err_invalid_xsqlda();
                }
            }

            ibase::isc_info_sql_relation => {
                let len = resp.get_u16_le()? as usize;

                let mut buff = vec![0; len];
                resp.copy_to_slice(&mut buff)?;

                if let Some(var) = xsqlda.get_mut(col_index) {
                    var.relation_name = String::from_utf8(buff).unwrap_or_default();
                } else {
                    return err_invalid_xsqlda();
                }
            }

            ibase::isc_info_sql_owner => {
                let len = resp.get_u16_le()? as usize;

                let mut buff = vec![0; len];
                resp.copy_to_slice(&mut buff)?;

                if let Some(var) = xsqlda.get_mut(col_index) {
                    var.owner_name = String::from_utf8(buff).unwrap_or_default();
                } else {
                    return err_invalid_xsqlda();
                }
            }

            ibase::isc_info_sql_alias => {
                let len = resp.get_u16_le()? as usize;

                let mut buff = vec![0; len];
                resp.copy_to_slice(&mut buff)?;

                if let Some(var) = xsqlda.get_mut(col_index) {
                    var.alias_name = Arc::from(String::from_utf8(buff).unwrap_or_default());
                } else {
                    return err_invalid_xsqlda();
                }
            }

            // End of this column data
            ibase::isc_info_sql_describe_end => {}

            // Data truncated
            ibase::isc_info_truncated => break true,

            // End of the data
            ibase::isc_info_end => break false,

            item => {
                return Err(FbError::Other(format!(
                    "Invalid item received in the xsqlda: {}",
                    item
                )));
            }
        }
    };

    Ok(truncated)
}

fn err_invalid_xsqlda<T>() -> Result<T, FbError> {
    Err(FbError::Other(
        "Invalid Xsqlda received from server".to_string(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Patched for SpelaionDB (PATCHED.md, 1): NUMERIC and DECIMAL, of every width, are the
    /// server's text; what was described is kept.
    #[test]
    fn fixed_point_is_requested_as_the_servers_text() {
        for (sqltype, length) in [
            (ibase::SQL_SHORT, 2),
            (ibase::SQL_LONG, 4),
            (ibase::SQL_INT64, 8),
            (ibase::SQL_INT128, 16),
        ] {
            let mut var = XSqlVar {
                sqltype: sqltype as i16 + 1,
                scale: -4,
                sqlsubtype: 2,
                data_length: length,
                ..Default::default()
            };

            var.coerce().unwrap();

            assert_eq!(var.sqltype, ibase::SQL_VARYING as i16 + 1);
            assert_eq!(var.scale, 0);
            assert_eq!(var.sqlsubtype, 0);
            assert_eq!(var.described_type, sqltype);
            assert_eq!(var.described_scale, -4);
            assert_eq!(var.described_subtype, 2);
            assert_eq!(var.described_length, length);

            let blr = xsqlda_to_blr(&[var]).unwrap();
            assert_eq!(blr[6], consts::blr::VARYING);
        }
    }

    /// Patched for SpelaionDB (PATCHED.md, 1): the types that used to fail, or came back as a
    /// timestamp, are the server's text.
    #[test]
    fn decfloat_zoned_date_and_time_are_the_servers_text() {
        for sqltype in [
            SQL_DEC16,
            SQL_DEC34,
            SQL_TIMESTAMP_TZ,
            SQL_TIMESTAMP_TZ_EX,
            SQL_TIME_TZ,
            SQL_TIME_TZ_EX,
            ibase::SQL_TYPE_DATE,
            ibase::SQL_TYPE_TIME,
        ] {
            let mut var = XSqlVar {
                sqltype: sqltype as i16,
                ..Default::default()
            };
            var.coerce().unwrap();
            assert_eq!(var.sqltype, ibase::SQL_VARYING as i16 + 1, "{sqltype}");
            assert_eq!(var.described_type, sqltype);
            assert!(var.data_length >= 32);
        }
    }

    /// Patched for SpelaionDB (PATCHED.md, 2 and 3).
    #[test]
    fn every_blob_sub_type_is_read_and_octets_are_bytes() {
        for subtype in [-1, 0, 1, 2, 7] {
            let mut var = XSqlVar {
                sqltype: ibase::SQL_BLOB as i16 + 1,
                sqlsubtype: subtype,
                ..Default::default()
            };
            var.coerce().unwrap();
            assert_eq!(var.sqltype, ibase::SQL_BLOB as i16 + 1);
        }
        let mut octets = XSqlVar {
            sqltype: ibase::SQL_TEXT as i16,
            sqlsubtype: CS_OCTETS,
            data_length: 16,
            ..Default::default()
        };
        octets.coerce().unwrap();
        assert!(octets.is_octets());
        let mut utf8 = XSqlVar {
            sqltype: ibase::SQL_VARYING as i16,
            sqlsubtype: 4,
            data_length: 16,
            ..Default::default()
        };
        utf8.coerce().unwrap();
        assert!(!utf8.is_octets());
    }

    #[test]
    fn integer_int128_is_preserved() {
        let mut var = XSqlVar {
            sqltype: ibase::SQL_INT128 as i16 + 1,
            scale: 0,
            sqlsubtype: 0,
            data_length: 16,
            ..Default::default()
        };

        var.coerce().unwrap();

        assert_eq!(var.sqltype, ibase::SQL_INT128 as i16 + 1);
        assert_eq!(var.scale, 0);
        assert_eq!(var.data_length, mem::size_of::<i128>() as i16);

        let blr = xsqlda_to_blr(&[var]).unwrap();
        assert_eq!(&blr[6..8], &[consts::blr::INT128, 0]);
    }
}
