# spelaiondb-plugin-firebird

Firebird for [SpelaionDB](https://github.com/spelaion-dev/spelaiondb), the desktop database
client: the engine's driver, served to SpelaionDB as a plugin.

SpelaionDB's engines are programs it starts and talks to over their standard input and output
(its ADR-041). This is the one for Firebird. It is built here, in its own repository, and
SpelaionDB pins by hash the exact release it was tested with (its ADR-042): you do not install
this by hand, it comes with SpelaionDB.

- **Protocol:** [SpelaionDB's plugin protocol](https://github.com/spelaion-dev/spelaiondb/blob/dev/docs/plugin-protocol.md),
  version 1.4. Experimental until SpelaionDB 1.0.
- **Engine:** `firebird`, Firebird 3, 4 and 5, through rsfbclient's pure Rust client (patched:
  `vendor/rsfbclient-rust/PATCHED.md`). No fbclient library is needed.
- **Cancel:** a running statement stops on cancel, with the wire encrypted or not. In a
  transaction of yours, what an `EXECUTE BLOCK` or a procedure had already written stays until you
  roll back.
- **TLS:** Firebird has none: use an SSH tunnel.
- **License:** Apache-2.0. The vendored client is MIT (`vendor/rsfbclient-rust/LICENSE`).

## Working on it

```bash
ci/services.sh
```

starts the test servers (Firebird 5 in Docker, one with wire encryption and one without),
and

```bash
SPELAION_TEST_FIREBIRD=127.0.0.1:13050 SPELAION_TEST_FIREBIRD_PLAIN=127.0.0.1:13051 cargo test
ci/more-tests.sh
```

run the type zoo, cancelling and the protocol's conformance set against this plugin's own
program, then the patched client's own tests. Without the variables the tests that need the
servers are skipped, which does not count as tested.

To try a build with SpelaionDB, point a development build of it at the program
(`SPELAION_DEV_PLUGIN_FIREBIRD=/path/to/target/debug/spelaiondb-plugin-firebird`, in
SpelaionDB's repository; a release build ignores that variable).

`AGENTS.md` has the rules. Reports and questions go to
[SpelaionDB's issues](https://github.com/spelaion-dev/spelaiondb/issues).
