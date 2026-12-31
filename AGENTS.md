# SpelaionDB's Firebird plugin — rules for agents

Firebird for [SpelaionDB](https://github.com/spelaion-dev/spelaiondb): the engine's driver, and
a small program that serves it to SpelaionDB over its plugin protocol. Apache-2.0.

**All the code is written by an agent and nobody reviews it line by line**: the compiler, the
tests and CI are the only reviewer. Write accordingly. SpelaionDB's own `AGENTS.md` and its
ADRs rule here too (above all ADR-041, ADR-042 and ADR-056, and `docs/plugin-protocol.md`); this
file says only what is different in this repository.

## Map
- `src/lib.rs`: the driver. It implements `Driver` and `Connection` of `spelaion-driver-api`
  (SpelaionDB's ADR-005). rsfbclient's client is synchronous, so each connection is a thread
  of its own (an actor) that the rest talks to through channels, as in the Oracle plugin.
- `src/exec.rs`: one statement and its transaction. **It runs Firebird SQL as it is written**:
  SpelaionDB's core splits, classifies and guards it. What a statement is (a query, `SET
  TRANSACTION`, `COMMIT`) is the server's answer to preparing it, never read from the text.
- `src/types.rs`: Firebird's types as Arrow columns, typed from what the server described
  (the patched client keeps it). **Nothing is rounded or dropped**: NUMERIC, DECIMAL, DECFLOAT,
  DATE, TIME and the zoned types come as the server's own text.
- `src/introspect.rs`: the explorer, from the `RDB$` system tables.
- `src/bin/spelaiondb-plugin-firebird.rs`: the program.
- `tests/firebird.rs`: the type zoo, transactions, a read-only connection, the explorer and
  cancelling against a real server. **A new type is added there first.**
  `tests/conformance.rs`: SpelaionDB's conformance set, and `plugin.toml` checked against the
  program.
- `vendor/rsfbclient-rust`: the wire protocol, patched. **Read its `PATCHED.md` before touching
  it or moving its version.** `ci/more-tests.sh` runs its own tests.
- `testing/compose.yaml` and `ci/services.sh`: Firebird 5.0.3 in 128 MB, twice: with the
  server's default wire encryption (13050) and with it disabled (13051).

## Which client, and what it cannot do
rsfbclient's pure Rust client: no fbclient library on the user's machine. It speaks the wire
protocol's versions 10 to 13 (Firebird 3's), which Firebird 3, 4 and 5 accept, logs in with
Srp256 or Srp, and encrypts with Arc4 when the server asks (the server's `WireCryptPlugin`
must list Arc4: Firebird 5's default does).
- **Cancel** is the patched client's `op_cancel` (`PATCHED.md`, 8), with the contract's
  `thread_cancel` (as in the Oracle plugin): it stops what was sent before it, queued or
  running, and never what is sent after it. The server acts on cancels only while a statement's
  or a query's own calls run, and drops them before freeing the statement and ending the
  transaction the plugin started for it (`fb_cancel_disable`): Firebird stops a rollback a
  cancel lands on, leaving its transaction open, and can keep a cancel that arrives as a call
  ends for the attachment's next call. `tests/firebird.rs` checks both, with the wire encrypted
  and not. The plugin's own transactions still wait at most `LOCK_TIMEOUT` seconds for a lock;
  a cancel stops the wait too.
- **What a cancel leaves as it is** (SpelaionDB's SDB-881):
  - An `EXECUTE BLOCK`, or a query of a procedure, that is cancelled in the user's transaction
    says "cancelled", and what it had written stays there until the user rolls back. To undo it,
    the plugin would have to add a savepoint of its own to every query of the user's.
  - A connection that nobody waits for is closed 10 seconds after a cancel that gets no answer. A
    statement queued behind the cancelled one then ends as a lost connection: SpelaionDB closes
    the tab's statements with it, so it sends none.
  - On Windows a read that waits ends only when the other end closes too, or when the system gives
    the line up. Until then two threads and the connection stay, for each tab closed that way.
    Another thread can only end that read by closing the socket under it, which needs `unsafe`.
    The program ends without waiting for them.
  - Not tried: a Firebird server on Windows, and how long Windows takes to give up a line that
    was cut.
- **No TLS**: Firebird has none. `require`, `verify-ca` and `verify-full` are refused; a tunnel
  is the way to TLS. No client certificate and no login as the operating system's user.
- **Firebird 3 or later**: the catalog queries read `RDB$IDENTITY_TYPE` and `RDB$FUNCTIONS`.

## Transactions
Firebird runs everything in a transaction.
- With none open, a statement gets one of its own (`READ COMMITTED RECORD_VERSION`, lock wait
  bounded), committed **before** the statement is said to be done (a change of metadata can
  still fail there) and rolled back when the statement fails.
- `SET TRANSACTION …` starts the transaction the server reads in it (the client never parses
  its options) and it lasts until `COMMIT` or `ROLLBACK`, which go through the protocol's own
  commit and rollback; `RETAIN` keeps it. A second `SET TRANSACTION` while one is open is
  refused. Savepoints are the server's.
- The explorer's queries run in read-only transactions of their own, never in the user's.

## Read-only connections
`ConnectParams::read_only` makes every transaction read-only: those the plugin starts are, and
one that a `SET TRANSACTION` starts is read back from `MON$TRANSACTIONS` and rolled back, with
an error, if the server made it writable. The server then refuses every write, also inside a
procedure and in an autonomous transaction. **What it does not stop** (`tests/firebird.rs`
checks it, so a change is seen): a sequence still moves on (`NEXT VALUE FOR`, `GEN_ID`), and a
global temporary table can be written. SpelaionDB's classification refuses those for agents.

## A plugin is the wire, not the rules
SpelaionDB's core splits, classifies and guards statements, keeps secrets, opens tunnels and
writes the audit (ADR-041 there). This plugin connects, runs what it is sent and introspects.
So, and these are not negotiable (`docs/plugin-protocol.md` in SpelaionDB's repository, "What a
plugin must never do"):

- **Standard output is the protocol and nothing else.** Never `println!`. What must be said
  goes to standard error, a line at a time. The patched client prints nothing.
- **The password arrives in `connect` and is written nowhere**: not to a log, an error, a
  file or the environment. The client's settings hold it, so they have no `Debug`.
- **It runs what it is sent.** It never decides whether a statement is a read, and never changes
  one.
- **Nothing is run again** after a connection is lost.
- **It ends when its standard input closes** (the SDK does this).
- It reads no configuration file, keychain or store of SpelaionDB's, and opens no tunnel: it
  connects to `connect_addr` when it is given one. The client's event channel (a second
  connection to a port the server names) is never used.
- **Nothing it runs on its own reads a table**: the explorer reads the `RDB$` tables only.

## The contract comes from SpelaionDB, by tag
`spelaion-driver-api`, `spelaion-plugin-sdk` and, for the tests, `spelaion-plugin-host` are git
dependencies on a tag of SpelaionDB's repository (`plugin-sdk-vX.Y.Z`), all on the same tag.

- **A protocol change is made there first** (the new version, with its tests), then here: move
  the tag, adapt, release. SpelaionDB then moves its pin.
- Arrow must stay the version SpelaionDB uses: batches cross between the two unchanged.
- `plugin.toml`'s `protocol` is what the SDK of that tag speaks; `tests/conformance.rs` fails
  if they differ.

## Releases
Pushing a tag `vX.Y.Z` (the version in `Cargo.toml`) runs the release every plugin shares (the
template's repository, called by commit): the four platforms, each archive with its SHA-256,
and notes that carry the pin in the form SpelaionDB's `plugins.toml` wants. **Nothing is signed
and no secret lives here**: a release reaches users only when SpelaionDB's repository pins its
hashes in a pull request of its own, whose CI runs SpelaionDB's tests through that exact build
(ADR-042 there).

## Branches
`main` is protected: it changes only through pull requests whose CI is green, and cannot be
force-pushed or deleted. A pull request that touches a file in `.github/CODEOWNERS` waits for an
owner. The work is tracked in SpelaionDB's tracker (Plane, project `SDB`): write the item's
identifier in the pull request's description, never in a commit subject.

## Before calling something done
- `cargo fmt --all`, `cargo clippy --all-targets -- -D warnings`.
- The tests against a real server (without the variables they are skipped, and that does
  **not** count as tested): `ci/services.sh`, then `SPELAION_TEST_FIREBIRD=127.0.0.1:13050
  SPELAION_TEST_FIREBIRD_PLAIN=127.0.0.1:13051 cargo test`, and `ci/more-tests.sh`.
- `cargo deny check` if dependencies change.
- A change to how values are laid out is checked against SpelaionDB too: build this program
  and run SpelaionDB's tests through it (`SPELAION_DEV_PLUGIN_FIREBIRD=<this program>` with a
  development build there).
