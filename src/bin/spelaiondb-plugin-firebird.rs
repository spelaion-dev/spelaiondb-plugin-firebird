//! The plugin's program: the Firebird driver served to SpelaionDB over its plugin protocol. It
//! hands the driver to `spelaion_plugin_sdk::run` and nothing else: standard output is the
//! protocol.

use std::sync::Arc;

use spelaion_driver_firebird::FirebirdDriver;
use spelaion_plugin_sdk::{Plugin, run};

#[tokio::main]
async fn main() {
    run(Plugin::new(
        "spelaiondb-plugin-firebird",
        env!("CARGO_PKG_VERSION"),
        vec![Arc::new(FirebirdDriver)],
    ))
    .await
}
