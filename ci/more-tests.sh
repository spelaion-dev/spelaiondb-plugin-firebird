#!/usr/bin/env bash
# The tests `cargo test` does not reach: those of rsfbclient-rust as this repository patched
# it (vendor/rsfbclient-rust/PATCHED.md), a crate of its own. CI runs this after the tests.
set -euo pipefail
cd "$(dirname "$0")/.."
cargo test --locked --manifest-path vendor/rsfbclient-rust/Cargo.toml
