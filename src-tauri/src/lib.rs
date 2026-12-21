#![warn(missing_docs)]

//! The home-lab-monitor core, shared by the desktop app and the headless CLI.
//!
//! The monitor backend ports here module by module (issue #13): config,
//! store, collector, server, entry. Config, store, collector, and server
//! have landed (tickets #15, #16, #17); the entry point (`src/main.rs`,
//! ticket #17) wires them for `--headless`.

pub mod collector;
pub mod config;
pub mod server;
pub mod store;

/// Install the global logging subscriber: human-readable fmt events on
/// stdout, levels from `RUST_LOG` (default `info` when unset or
/// unparseable).
///
/// The entry point (ticket #17) calls this once at startup, before logging
/// [`config::Resolution::warnings`] and per-pass harvest errors; the
/// `tracing-log` bridge (a default `tracing-subscriber` feature) also
/// captures the `log`-facade records Tauri emits at #18.
///
/// # Errors
/// Propagates the subscriber-init failure — a global default already
/// installed (a second call, or a host that set one first).
pub fn init_logging() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    tracing_subscriber::fmt::Subscriber::builder()
        .with_env_filter(filter)
        .try_init()
}
