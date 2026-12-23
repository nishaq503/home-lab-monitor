//! Entry point: bare invocation starts the resident desktop shell
//! (ticket #18); `--headless` runs the headless CLI (spec #13 story 19)
//! for desktop-less machines. Both modes share one config loader and
//! the core modules; the shell adds the owner/attach probe, window,
//! tray, and single-instance handoff (`gui`).
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod gui;

use home_lab_monitor::{bridge, collector, config, server, store};
use std::sync::Arc;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    // Tool subcommands (the stub fixture server, the footprint sampler)
    // dispatch before the config boundary and logging: an interface, not
    // a monitor mode; the stub's URL line on stdout is the contract.
    match args.first().map(String::as_str) {
        Some("stub") => {
            return home_lab_monitor::stub::cmd_stub(&args[1..])
                .map_err(|e| -> Box<dyn std::error::Error> { e });
        }
        Some("dispatcher") => {
            return home_lab_monitor::dispatcher::cmd_dispatcher()
                .map_err(|e| -> Box<dyn std::error::Error> { e });
        }
        Some("sample") | Some("measure") => {
            return home_lab_monitor::footprint::cmd_footprint(&args)
                .map_err(|e| -> Box<dyn std::error::Error> { e });
        }
        _ => {}
    }
    // Mode flags belong to the entry point, not `parse_flags`; strip
    // them before the config boundary.
    let headless = args.iter().any(|a| a == "--headless");
    let rest: Vec<String> = args.into_iter().filter(|a| a != "--headless").collect();
    let flags = config::parse_flags(&rest)?;

    home_lab_monitor::init_logging().map_err(|e| -> Box<dyn std::error::Error> { e })?;

    if headless {
        run_headless(&flags)
    } else {
        gui::run(&flags)
    }
}

/// Headless CLI: wire config, store, collector, and server into the
/// running monitor — poll loop on its own thread, dashboard bound and
/// served until the process ends. A bind failure stays a hard error;
/// the owner/attach probe is the desktop shell's (see `gui`).
fn run_headless(flags: &config::Flags) -> Result<(), Box<dyn std::error::Error>> {
    let resolution = config::load(flags)?;
    for warning in &resolution.warnings {
        tracing::warn!("{warning}");
    }
    let cfg = &resolution.config;

    let engine_ids: Vec<&str> = cfg.engines.iter().map(|e| e.id.as_str()).collect();
    let store = Arc::new(store::Store::open(
        &cfg.db_path,
        &cfg.node_name,
        &engine_ids,
    )?);
    let engine = collector::create(&cfg.engines[0].id, &cfg.engines[0].url, cfg.http_timeout_s)?;
    let poller = Arc::new(collector::Poller::new(
        engine,
        Arc::clone(&store),
        cfg.tick_s,
    ));

    // Poll loop runs for life of process; its stop signal is process
    // ending (Python-era `collector.start()`/`stop()` bracket). When `main`
    // returns, runtime exits and this thread dies with it.
    let poller_thread = Arc::clone(&poller);
    std::thread::spawn(move || poller_thread.run());

    let server = server::Server::bind(&cfg.host, cfg.port, Arc::clone(&store), poller)?;
    let dashboard = server.local_addr().map_or_else(
        || format!("http://{}:{}", cfg.host, cfg.port),
        |addr| format!("http://{addr}"),
    );
    tracing::info!("home-lab-monitor: dashboard at {dashboard}");
    tracing::info!(
        "home-lab-monitor: {} {} · tick {}s · db {}",
        cfg.engines[0].id,
        cfg.engines[0].url,
        cfg.tick_s,
        cfg.db_path.display()
    );

    // The Bridge (ticket #65): flag-gated agent control, headless-only.
    // Its children ride the process — exit closes the pipes and each omp
    // takes the EOF shutdown (<0.5 s, session flushed; #52).
    let bridge = if cfg.agent.enabled {
        match headless_bridge(cfg) {
            Ok(bridge) => {
                bridge.start();
                Some(bridge)
            }
            Err(e) => {
                tracing::error!("agent enabled but the bridge is unavailable: {e}");
                None
            }
        }
    } else {
        None
    };

    server.serve()?;
    if let Some(bridge) = &bridge {
        bridge.stop();
    }
    Ok(())
}

/// Build the Bridge from the resolved Node config: state file under the
/// config dir (0600, ticket #63's convention), sessions under the data
/// dir.
fn headless_bridge(cfg: &config::Config) -> Result<bridge::Bridge, Box<dyn std::error::Error>> {
    let config_dir =
        config::config_dir().ok_or("no platform config dir for the bridge state file")?;
    let data_dir = config::data_dir().ok_or("no platform data dir for bridge sessions")?;
    Ok(bridge::Bridge::new(
        bridge::BridgeConfig {
            omp_bin: cfg.agent.omp_bin.clone(),
            repos: cfg.repos.clone(),
            state_path: config_dir.join("bridge").join("state.json"),
            session_dir: data_dir.join("omp-sessions"),
            backoff_base: bridge::BridgeConfig::DEFAULT_BACKOFF_BASE,
            backoff_cap: bridge::BridgeConfig::DEFAULT_BACKOFF_CAP,
            healthy_after: bridge::BridgeConfig::DEFAULT_HEALTHY_AFTER,
        },
        Arc::new(bridge::LogSink),
    ))
}
