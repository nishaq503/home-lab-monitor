#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod gui;

use home_lab_monitor::{
    archive, bridge, collector, config, delivery, fleet, hub, interaction, manage, routing,
    secrets, server, slack, storage_box, store,
};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("stub") => {
            return home_lab_monitor::stub::cmd_stub(&args[1..])
                .map_err(|e| -> Box<dyn std::error::Error> { e });
        }
        Some("dispatcher") => {
            return home_lab_monitor::dispatcher::cmd_dispatcher()
                .map_err(|e| -> Box<dyn std::error::Error> { e });
        }
        Some("archive-receive") => {
            return home_lab_monitor::archive::cmd_archive_receive()
                .map_err(|e| -> Box<dyn std::error::Error> { e });
        }
        Some("mcp-slack") => {
            return home_lab_monitor::mcp_slack::cmd_mcp_slack()
                .map_err(|e| -> Box<dyn std::error::Error> { e });
        }
        Some("sample") | Some("measure") => {
            return home_lab_monitor::footprint::cmd_footprint(&args)
                .map_err(|e| -> Box<dyn std::error::Error> { e });
        }
        _ => {}
    }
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
    let collectors = cfg
        .engines
        .iter()
        .map(|e| collector::create(&e.id, &e.url, cfg.http_timeout_s))
        .collect::<Result<Vec<_>, _>>()?;
    let maintenance = Arc::new(AtomicBool::new(false));
    let delivery = Arc::new(delivery::Delivery::new(
        cfg.delivery.clone(),
        Arc::clone(&maintenance),
        None,
        cfg.http_timeout_s,
    ));
    let poller = Arc::new(collector::Poller::new(
        collectors,
        Arc::clone(&store),
        cfg.tick_s,
        cfg.alerts.clone(),
        Some(Arc::clone(&delivery)),
    ));

    poller.run();
    delivery.spawn_deadman(poller.alive());

    let registry = match (cfg.storage_box.receive, cfg.storage_box.dir.as_deref()) {
        (true, Some(dir)) => {
            let dir = storage_box::prepare_receive(dir)?;
            tracing::info!(
                "home-lab-monitor: storage box receiving into {}",
                dir.display()
            );
            hub::TokenRegistry::open_receive(&dir)
        }
        _ => hub::TokenRegistry::open_default(),
    };
    let hub_ctx = Arc::new(hub::HubContext::new(cfg.flush_interval_s, registry));
    let basic = basic_credential(&cfg.host, cfg.port)?;
    let manage = Arc::new(manage::ManageApi::open(
        Arc::clone(&store),
        &config::config_dir().ok_or("no platform config dir")?,
        cfg.config_history_repo.as_deref(),
        manage::box_target(cfg),
    ));
    let server = server::Server::bind(
        &cfg.host,
        cfg.port,
        Arc::clone(&store),
        poller,
        Arc::clone(&hub_ctx),
        basic,
        Some(manage),
    )?;
    if let Some(url) = &cfg.hub_url {
        Arc::new(hub::Pusher::new(
            Arc::clone(&store),
            url,
            cfg.hub_token.clone(),
            cfg.flush_interval_s,
            cfg.http_timeout_s,
            hub::Failover {
                url: cfg.storage_box.url.clone(),
                after_s: cfg.failover_after_s,
                buffer_ticks: cfg.failover_buffer_ticks,
            },
        ))
        .run();
        tracing::info!("home-lab-monitor: pushing ticks to {url}");
    }

    if let Some(node) = &cfg.storage_box.node {
        match storage_box::BoxPusher::from_config(&cfg.storage_box, Arc::clone(&store)) {
            Ok(pusher) => {
                Arc::new(pusher).run();
                tracing::info!("home-lab-monitor: pushing snapshots to storage box {node}");
            }
            Err(e) => tracing::warn!(error = %e, "storage box snapshot push disabled"),
        }
    }

    archive::spawn_auto(cfg, Arc::clone(&store), Some(Arc::clone(&delivery)));

    if cfg.storage_box.node.is_some()
        && let Some(url) = &cfg.storage_box.url
    {
        hub::spawn_gap_pull(
            Arc::clone(&store),
            url,
            hub_ctx.registry(),
            cfg.http_timeout_s,
        );
    }

    let dashboard = server.local_addr().map_or_else(
        || format!("http://{}:{}", cfg.host, cfg.port),
        |addr| format!("http://{addr}"),
    );
    tracing::info!("home-lab-monitor: dashboard at {dashboard}");
    let engines = cfg
        .engines
        .iter()
        .map(|e| format!("{} {}", e.id, e.url))
        .collect::<Vec<_>>()
        .join(", ");
    tracing::info!(
        "home-lab-monitor: {engines} · tick {}s · db {}",
        cfg.tick_s,
        cfg.db_path.display()
    );

    let bridge = if cfg.agent.enabled {
        match headless_bridge(cfg, &store, &maintenance) {
            Ok((bridge, transport, routing)) => {
                bridge.start();
                Some((bridge, transport, routing))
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
    if let Some((bridge, transport, routing)) = &bridge {
        bridge.stop();
        if let Some(routing) = routing {
            routing.stop();
        }
        if let Some(transport) = transport {
            transport.stop();
        }
    }
    Ok(())
}

type HeadlessBridge = (
    Arc<bridge::Bridge>,
    Option<Arc<slack::SlackTransport>>,
    Option<Arc<routing::Routing>>,
);

fn headless_bridge(
    cfg: &config::Config,
    store: &Arc<store::Store>,
    maintenance: &Arc<AtomicBool>,
) -> Result<HeadlessBridge, Box<dyn std::error::Error>> {
    let config_dir =
        config::config_dir().ok_or("no platform config dir for the bridge state file")?;
    let data_dir = config::data_dir().ok_or("no platform data dir for bridge sessions")?;
    let mut transport = None;
    let sink: Arc<dyn bridge::RecoverySink> = match slack_transport(cfg, store)? {
        Some(t) => {
            let sink: Arc<dyn bridge::RecoverySink> = t.clone();
            transport = Some(t);
            sink
        }
        None => Arc::new(bridge::LogSink),
    };
    let bridge = Arc::new(bridge::Bridge::new(
        bridge::BridgeConfig {
            omp_bin: cfg.agent.omp_bin.clone(),
            repos: cfg.repos.clone(),
            state_path: config_dir.join("bridge").join("state.json"),
            session_dir: data_dir.join("omp-sessions"),
            backoff_base: bridge::BridgeConfig::DEFAULT_BACKOFF_BASE,
            backoff_cap: bridge::BridgeConfig::DEFAULT_BACKOFF_CAP,
            healthy_after: bridge::BridgeConfig::DEFAULT_HEALTHY_AFTER,
            audit: Some(Arc::clone(store)),
        },
        sink,
    ));
    let mut routing = None;
    if let Some(t) = &transport {
        let interaction = interaction::wire(&bridge, t, Arc::clone(store));
        let router = routing::Routing::new(
            t.clone(),
            interaction,
            cfg.repos.iter().map(|r| r.name.clone()).collect(),
            delivery::SuppressionGate::new(cfg.delivery.quiet_hours, Arc::clone(maintenance)),
            routing::DEFAULT_DIGEST_CADENCE,
            cfg.agent.hooks_spool.clone(),
            Some(Arc::clone(store)),
        );
        bridge.attach_routing(Arc::clone(&router));
        let fleet = Arc::new(fleet::FleetManager::new(
            Arc::clone(&bridge),
            t.clone(),
            Arc::clone(&router) as Arc<dyn interaction::InboundRouter>,
            cfg.repos.clone(),
            cfg.node_name.clone(),
            cfg.agent.home_repo.clone(),
            std::time::Duration::from_secs_f64(cfg.agent.idle_timeout_s),
            std::time::Duration::from_secs_f64(cfg.agent.proposal_ttl_s),
            Some(Arc::clone(store)),
        ));
        t.set_router(fleet as Arc<dyn interaction::InboundRouter>);
        routing = Some(router);
    }
    Ok((bridge, transport, routing))
}

fn slack_transport(
    cfg: &config::Config,
    store: &Arc<store::Store>,
) -> Result<Option<Arc<slack::SlackTransport>>, Box<dyn std::error::Error>> {
    let Some(token) = secrets::NodeSecrets::open_default()?.slack_token()? else {
        tracing::warn!(
            "agent enabled but no slack bot token in the 0600 store; chat transport inert (#73)"
        );
        return Ok(None);
    };
    let repos: Vec<String> = cfg.repos.iter().map(|r| r.name.clone()).collect();
    let pin = slack::ReplyPin {
        user_id: cfg.agent.slack_user_id.clone(),
        team_id: cfg.agent.slack_team_id.clone(),
    };
    match slack::SlackTransport::start(
        slack::SlackConfig::production(repos, pin),
        token,
        Some(Arc::clone(store)),
    ) {
        Ok(transport) => Ok(Some(transport)),
        Err(e) => {
            tracing::warn!(error = %e, "slack transport failed to start; the bridge rides the log sink");
            Ok(None)
        }
    }
}

fn basic_credential(
    host: &str,
    port: u16,
) -> Result<Option<secrets::BasicCredential>, Box<dyn std::error::Error>> {
    if config::is_loopback(host) {
        return Ok(None);
    }
    let store = secrets::HubSecrets::open_default()?;
    let credential = store.basic_auth_or_generate()?;
    tracing::warn!(
        "dashboard exposed on {host}:{port}; HTTP Basic required — credential at {}",
        store.basic_auth_path().display()
    );
    Ok(Some(credential))
}
