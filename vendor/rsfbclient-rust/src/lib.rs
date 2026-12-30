//! Firebird client implementation in pure rust

mod arc4;
mod blr;
mod client;
mod consts;
mod events;
mod raw;
mod srp;
mod stream;
mod util;
mod wire;
mod xsqlda;

pub use client::{DbHandle, RustFbClient, RustFbClientAttachmentConfig, StmtHandle, TrHandle};
pub use raw::RawValue;
// Patched for SpelaionDB (PATCHED.md, 8): whether a call was stopped by a cancel.
pub use stream::is_cancelled;
// Patched for SpelaionDB (PATCHED.md, 12): whether the server ended the attachment.
pub use stream::is_shut_down;
// Patched for SpelaionDB (PATCHED.md, 8): what sends `op_cancel` from another thread.
pub use stream::CancelSender;
// Patched for SpelaionDB (PATCHED.md, 4): a prepared statement, whose columns it tells.
pub use client::StmtHandleData;
// Patched for SpelaionDB (PATCHED.md, 4): what a prepared statement's columns were described as.
pub use xsqlda::{
    XSqlVar, SQL_DEC16, SQL_DEC34, SQL_TIMESTAMP_TZ, SQL_TIMESTAMP_TZ_EX, SQL_TIME_TZ,
    SQL_TIME_TZ_EX,
};

#[cfg(feature = "fuzz_testing")]
pub use self::{blr::*, wire::*, xsqlda::*};
