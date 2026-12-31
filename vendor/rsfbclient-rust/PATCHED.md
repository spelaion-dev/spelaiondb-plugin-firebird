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

8. **Cancel (`op_cancel`).** The release never sent it. It has to reach the server while
   the connection's thread is blocked reading the answer to a statement, and with wire
   encryption on (Arc4) each direction's cipher state moves on with every byte.
   - `stream.rs` splits the socket in two halves (`TcpStream::try_clone`). The reading half
     and its cipher stay with the connection's thread. The writing half and its cipher are
     shared behind a lock with `CancelSender`s: the thread's writes are kept until `flush`
     (or its next read) and sent whole under that lock, so packets from two threads never
     interleave and one cipher stream covers them all. `Arc4Stream` is gone; `arc4.rs`
     keeps the cipher.
   - `RustFbClient::cancel_sender` gives the handle (`None` before protocol 12, which has no
     `op_cancel`); `CancelSender::cancel` sends `fb_cancel_raise`, from any thread.
   - `RustFbClient::cancel_operation` sends any `fb_cancel_*` from the connection's own
     thread, as fbclient's `fb_cancel_operation`: `fb_cancel_disable` and `fb_cancel_enable`.
   - `is_cancelled` tells a call a cancel stopped (`isc_cancelled`): the client keeps the
     message, not the code, and the message is the client's own text for that code.
   - Seen on Firebird 5, and why the plugin holds cancels between statements
     (`fb_cancel_disable`): a cancel stops a rollback too, which then leaves its transaction
     open; and a cancel that arrives as a call ends can be kept and fail the attachment's
     next call. `fb_cancel_disable` drops cancels and forgets a kept one.
9. **A lazy answer that is an error.** `free_statement`'s answer comes with the next call
   (`lazy_count`). When it was an error (a statement the server could not free, say
   because a cancel landed on it) it was returned as the next call's error, and that
   call's own answer stayed in the stream for the call after it, which read it as its
   own: the connection was out of step from then on. It is now read and dropped.
10. **A login on a server whose wire is not encrypted.** With `WireCrypt = Disabled` the
    server answers `op_accept_data` and the client logs in during the attach, with a proof
    in the attach's parameters. The proof was of the user's name as typed, the server's of
    the name as it keeps it (uppercased unless quoted), so every such login failed ("Your
    user name and password are not defined"). The proof now uses the same name as the login
    over `op_cont_auth` does.
11. **A statement that has run, told apart from what is asked about it.** `execute` runs the
    statement and then asks how many rows it changed, and `execute2` then reads the blobs of its
    row. A cancel that landed on those failed the call, though the statement had run.
    `execute_only` and `affected_rows` are the two halves of `execute`, so that cancels are held
    between them, and `execute2_then_hold` holds them itself before it reads a blob.
12. **A lost connection is one.** A connection the server closed was `FbError::Other`, as any
    text; it is `FbError::Io` now. `is_shut_down` tells the server's own words for an attachment
    that it ended. `CancelSender::close` closes the connection from another thread, through
    the socket as it was connected: on Windows a clone can fail to close it.

When upgrading, start from the new release as published, and reapply each change or drop
it where the upstream code now does the same. Then run `ci/more-tests.sh` (this crate's
own tests) and the plugin's tests against the servers of `testing/compose.yaml`: the type
zoo, above all NUMERIC(18,x), INT128, DECFLOAT, the zoned types and `OCTETS`, and cancelling
with the wire encrypted and not.
