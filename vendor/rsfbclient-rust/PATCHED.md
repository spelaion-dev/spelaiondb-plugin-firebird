# rsfbclient-rust 0.29.0, patched for SpelaionDB

This is the crates.io release of rsfbclient's pure Rust client (MIT,
`rsfbclient-rust-0.29.0.crate`, SHA-256
`55681e160ff0e41291aed2a530571035cddd838e65b7b4888d86ff3e159a5dca`). It is used
through `[patch.crates-io]`, and only the library is kept. The crate carries no license
file, so `LICENSE` is the MIT license of its repository
(`github.com/fernandobatels/rsfbclient`). The first commit that adds this folder holds the
release as it was. Every change since then is marked
`Patched for SpelaionDB (PATCHED.md, n)` in the code. The fork is ours to keep: by the
maintainers' decision, no issues or pull requests are opened upstream.

1. **The server's own text for what has no exact form here.** The release asked the server
   to convert every NUMERIC and DECIMAL to a double, so `NUMERIC(18,2)` lost digits past
   2^53. It refused DECFLOAT and the types with a time zone ("Unsupported column type"),
   and read DATE and TIME as timestamps.
   - `XSqlVar::coerce` now asks for these as text (`SQL_VARYING`): NUMERIC and DECIMAL
     of every width (`SMALLINT`, `INTEGER`, `BIGINT` and `INT128` with a scale),
     `DECFLOAT(16)` and `DECFLOAT(34)`, `DATE`, `TIME`, `TIME WITH TIME ZONE` and
     `TIMESTAMP WITH TIME ZONE` (and their `_EX` forms). The server writes the value as
     it would for `CAST(x AS VARCHAR(n))`: every digit, the zone's name.
   - What the server described is kept in `XSqlVar::described_type`, `described_subtype`,
     `described_scale` and `described_length`. The plugin types its columns from them.
   - Firebird 4's type numbers are named (`SQL_DEC16`, `SQL_TIMESTAMP_TZ`…), as
     `sqlda_pub.h` numbers them.
2. **Blobs of every sub type.** The release refused a blob whose sub type was above 1, and
   decoded negative (user-defined) sub types as text. Sub type 1 is text and every other
   one is bytes.
3. **`OCTETS` is bytes.** A `CHAR` or `VARCHAR` of the character set `OCTETS` (a UUID, a
   hash) was decoded as text in the connection's character set, and failed on bytes that
   are not valid there. It now comes back as bytes (`SqlType::Binary`).
4. **What a statement's columns are.** `StmtHandleData::columns()` gives the prepared
   statement's `XSqlVar`s; `lib.rs` now exports `StmtHandleData`, `XSqlVar` and the type
   numbers.
5. **A connect timeout.** `RustFbClientAttachmentConfig::connect_timeout` bounds opening
   the socket (each address the host names, in turn). The release waited as long as the
   system did.
6. **Nothing is ever printed.** The only prints were in an ignored test that connected to a
   server on this machine; it is removed. No code path writes to standard output or
   standard error: a plugin's standard output is its protocol.
7. **A transaction a `SET TRANSACTION` starts.** `RustFbClient::start_transaction_sql`
   sends the statement as an immediate execution with no transaction (handle 0), as the
   native client does, and returns the handle of the transaction the server started. Its
   options (read only, isolation, wait) are the server's reading of the statement: the
   client never parses it.

**Not done: cancel.** The client never sends `op_cancel`. It would have to be written to
the socket while another call blocks reading it, and with wire encryption on (Arc4) the
cipher state of the writing half is shared, so the socket's writer would have to be
shared behind a lock. Until then the plugin says it cannot cancel (SpelaionDB's Plane
card for it is linked from SDB-319).

When upgrading, start from the new release as published, and reapply each change or drop
it where the upstream code now does the same. Then run `ci/more-tests.sh` (this crate's
own tests) and the plugin's tests against the servers of `testing/compose.yaml`: the type
zoo, above all NUMERIC(18,x), INT128, DECFLOAT, the zoned types and `OCTETS`.
