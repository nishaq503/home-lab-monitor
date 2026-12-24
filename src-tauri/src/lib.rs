#![warn(missing_docs)]

//! home-lab-monitor core, shared by desktop app and headless CLI.
//!
//! Monitor backend ports here module by module (issue #13): config,
//! store, collector, server, shell, entry. Config, store, collector,
//! server, and shell landed (tickets #15, #16, #17, #18); the entry
//! point (`src/main.rs`) wires them: bare invocation runs the desktop
//! shell, `--headless` runs the CLI.

pub mod archive;
pub mod audit;
pub mod bridge;
pub mod collector;
pub mod config;
pub mod config_history;
pub mod delivery;
pub mod dispatcher;
pub mod download;
pub mod fleet;
pub mod footprint;
pub mod hub;
pub mod interaction;
pub mod manage;
pub mod mcp_slack;
pub mod routing;
pub mod rules;
pub mod secrets;
pub mod server;
pub mod shell;
pub mod slack;
pub mod ssh;
pub mod storage_box;
pub mod store;
pub mod stub;
#[cfg(test)]
mod testutil;
pub mod verb_adapters;

/// Install global logging subscriber: human-readable fmt events on
/// stdout, levels from `RUST_LOG` (default `info` when unset or
/// unparseable).
///
/// Entry point (ticket #17) calls this once at startup, before logging
/// [`config::Resolution::warnings`] and per-pass harvest errors;
/// `tracing-log` bridge (default `tracing-subscriber` feature) also
/// captures `log`-facade records Tauri emits at #18.
///
/// # Errors
/// Propagates subscriber-init failure — a global default already
/// installed (second call, or a host that set one first).
pub fn init_logging() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    tracing_subscriber::fmt::Subscriber::builder()
        .with_env_filter(filter)
        .try_init()
}
