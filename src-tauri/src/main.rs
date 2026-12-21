//! Headless entry point: `home-lab-monitor [--headless] [config flags]`.
//!
//! Wires the four core modules — config, store, collector, server — into the
//! running monitor: resolve the configuration, open the store, start the
//! poll loop on its own thread, bind the dashboard, and serve until the
//! process ends. `--headless` is accepted but inert until the desktop shell
//! (ticket #18) makes the GUI the default; a bare invocation already runs the
//! monitor, so the parity harness drives this binary directly.
//!
//! Logging goes to stdout via [`home_lab_monitor::init_logging`]; a fatal
//! startup error returns `Err` so the runtime prints it to stderr and exits
//! non-zero (no `println!`/`exit` — the crate's lint gate forbids them).

use std::sync::Arc;

use home_lab_monitor::{collector, config, server, store};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Mode flags belong to the entry point, not `parse_flags`; strip them
    // before the config boundary. `--headless` is a no-op until #18.
    let args: Vec<String> = std::env::args()
        .skip(1)
        .filter(|a| a != "--headless")
        .collect();
    let flags = config::parse_flags(&args)?;

    home_lab_monitor::init_logging().map_err(|e| -> Box<dyn std::error::Error> { e })?;

    let resolution = config::load(&flags);
    for warning in &resolution.warnings {
        tracing::warn!("{warning}");
    }
    let cfg = &resolution.config;

    let store = Arc::new(store::Store::open(&cfg.db_path, &cfg.node_name)?);
    let engine = collector::create(&cfg.engine, &cfg.basalt_url, cfg.http_timeout_s)?;
    let poller = Arc::new(collector::Poller::new(
        engine,
        Arc::clone(&store),
        cfg.tick_s,
    ));

    // The poll loop runs for the life of the process; its stop signal is the
    // process ending (the Python-era `collector.start()`/`stop()` bracket).
    // When `main` returns the runtime exits and this thread dies with it.
    let poller_thread = Arc::clone(&poller);
    std::thread::spawn(move || poller_thread.run());

    let server = server::Server::bind(&cfg.host, cfg.port, Arc::clone(&store), poller)?;
    let dashboard = server.local_addr().map_or_else(
        || format!("http://{}:{}", cfg.host, cfg.port),
        |addr| format!("http://{addr}"),
    );
    tracing::info!("home-lab-monitor: dashboard at {dashboard}");
    tracing::info!(
        "home-lab-monitor: Basalt {} · tick {}s · db {}",
        cfg.basalt_url,
        cfg.tick_s,
        cfg.db_path.display()
    );

    server.serve()?;
    Ok(())
}
