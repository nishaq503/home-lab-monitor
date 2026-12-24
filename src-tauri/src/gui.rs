use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use home_lab_monitor::{
    archive, collector, config, delivery, hub, manage, server, shell, storage_box, store,
};
use serde_json::{Value, json};
use tauri::menu::{CheckMenuItem, IsMenuItem, Menu, MenuItem, PredefinedMenuItem};
use tauri::{Manager, WebviewUrl, WebviewWindowBuilder, WindowEvent};
use tauri_plugin_autostart::ManagerExt;

const WINDOW_LABEL: &str = "main";
const WIZARD_LABEL: &str = "wizard";
const SETTINGS_LABEL: &str = "settings";
const TRAY_REFRESH_S: u64 = 2;

struct ShellState {
    flags: config::Flags,
}

struct TrayChrome {
    node: MenuItem<tauri::Wry>,
    liveness: MenuItem<tauri::Wry>,
    autostart: CheckMenuItem<tauri::Wry>,
    maintenance: CheckMenuItem<tauri::Wry>,
}

pub fn run(flags: &config::Flags) -> Result<(), Box<dyn std::error::Error>> {
    let resolution = config::load(flags)?;
    for warning in &resolution.warnings {
        tracing::warn!("{warning}");
    }
    let cfg = &resolution.config;

    if cfg.port == 0 {
        return Err("--port 0 is headless-only; the desktop shell needs a fixed port".into());
    }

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
    let maintenance = Arc::new(AtomicBool::new(false));
    let delivery = Arc::new(delivery::Delivery::new(
        cfg.delivery.clone(),
        Arc::clone(&maintenance),
        None,
        cfg.http_timeout_s,
    ));

    let wizard = !config::config_file_path().is_some_and(|path| path.exists());

    let mut local_backend = wizard;
    if !wizard {
        match shell::probe(&cfg.host, cfg.port)? {
            shell::InstanceMode::Owner => {
                start_backend(cfg, &hub_ctx, &delivery)?;
                local_backend = true;
            }
            shell::InstanceMode::Attach => tracing::info!(
                "home-lab-monitor: {}:{} held by a running monitor — attaching",
                cfg.host,
                cfg.port
            ),
        }
    }

    tauri::Builder::default()
        .plugin(tauri_plugin_single_instance::init(|app, _argv, _cwd| {
            show_main(app);
        }))
        .plugin(tauri_plugin_autostart::init(
            tauri_plugin_autostart::MacosLauncher::LaunchAgent,
            None,
        ))
        .plugin(tauri_plugin_notification::init())
        .manage(ShellState {
            flags: flags.clone(),
        })
        .manage(hub_ctx)
        .manage(Arc::clone(&delivery))
        .manage(maintenance)
        .invoke_handler(tauri::generate_handler![
            wizard_initial,
            wizard_test,
            wizard_finish,
            settings_load,
            settings_save,
            settings_set_autostart,
            pairing_list,
            pairing_mint
        ])
        .setup(move |app| {
            if wizard {
                open_wizard(app.handle())?;
            } else {
                open_dashboard(app.handle(), &resolution)?;
            }
            let tray = build_tray(app, &resolution, local_backend)?;
            app.manage(tray);
            let delivery = app.state::<Arc<delivery::Delivery>>().inner().clone();
            let app_handle = app.handle().clone();
            delivery.set_tray_sink(Arc::new(move |event: &delivery::AlertEvent| {
                use tauri_plugin_notification::NotificationExt;
                let tier = event.tier.as_str();
                let title = if event.resolved {
                    format!("home-lab-monitor — {tier} alert resolved")
                } else {
                    format!("home-lab-monitor — {tier} alert")
                };
                let value = event
                    .value
                    .map_or_else(|| "—".to_owned(), |v| format!("{v:.1}"));
                let body = format!("{} · {} · {}", event.rule, event.target, value);
                let result = app_handle
                    .notification()
                    .builder()
                    .title(title)
                    .body(body)
                    .show();
                if let Err(e) = result {
                    tracing::warn!("tray notification failed: {e}");
                }
            }));
            spawn_tray_updates(app.handle().clone());
            Ok(())
        })
        .run(tauri::generate_context!())?;
    Ok(())
}

fn open_dashboard(app: &tauri::AppHandle, resolution: &config::Resolution) -> tauri::Result<()> {
    if app.get_webview_window(WINDOW_LABEL).is_some() {
        return Ok(());
    }
    let url: tauri::Url = shell::window_url(&resolution.config.host, resolution.config.port)
        .parse()
        .map_err(tauri::Error::InvalidUrl)?;
    let window = WebviewWindowBuilder::new(app, WINDOW_LABEL, WebviewUrl::External(url))
        .title("home-lab-monitor")
        .inner_size(1280.0, 860.0)
        .build()?;
    let win = window.clone();
    let hub = app.state::<Arc<hub::HubContext>>().inner().clone();
    window.on_window_event(move |event| match event {
        WindowEvent::CloseRequested { api, .. } => {
            api.prevent_close();
            let _ = win.hide();
        }
        WindowEvent::Focused(focused) => hub.presence().set_focused(*focused),
        _ => {}
    });
    Ok(())
}

fn open_wizard(app: &tauri::AppHandle) -> tauri::Result<()> {
    WebviewWindowBuilder::new(app, WIZARD_LABEL, WebviewUrl::App("wizard.html".into()))
        .title("home-lab-monitor — first run")
        .inner_size(560.0, 680.0)
        .resizable(false)
        .build()?;
    Ok(())
}

fn open_settings(app: &tauri::AppHandle) {
    if let Some(window) = app.get_webview_window(SETTINGS_LABEL) {
        let _ = window.show();
        let _ = window.set_focus();
        return;
    }
    if let Err(e) =
        WebviewWindowBuilder::new(app, SETTINGS_LABEL, WebviewUrl::App("settings.html".into()))
            .title("home-lab-monitor — settings")
            .inner_size(520.0, 600.0)
            .resizable(false)
            .build()
    {
        tracing::error!("settings window failed to open: {e}");
    }
}

fn start_backend(
    cfg: &config::Config,
    hub_ctx: &Arc<hub::HubContext>,
    delivery: &Arc<delivery::Delivery>,
) -> Result<(), Box<dyn std::error::Error>> {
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
    let poller = Arc::new(collector::Poller::new(
        collectors,
        Arc::clone(&store),
        cfg.tick_s,
        cfg.alerts.clone(),
        Some(Arc::clone(delivery)),
    ));
    poller.run();
    delivery.spawn_deadman(poller.alive());

    let basic = crate::basic_credential(&cfg.host, cfg.port)?;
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
        Arc::clone(hub_ctx),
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

    archive::spawn_auto(cfg, Arc::clone(&store), Some(Arc::clone(&delivery)));

    let engines = cfg
        .engines
        .iter()
        .map(|e| format!("{} {}", e.id, e.url))
        .collect::<Vec<_>>()
        .join(", ");
    tracing::info!(
        "home-lab-monitor: owner mode — dashboard at {} · {engines} · tick {}s · db {}",
        shell::window_url(&cfg.host, cfg.port),
        cfg.tick_s,
        cfg.db_path.display()
    );
    std::thread::spawn(move || {
        if let Err(e) = server.serve() {
            tracing::error!("dashboard server stopped: {e}");
        }
    });
    Ok(())
}

fn build_tray(
    app: &tauri::App,
    resolution: &config::Resolution,
    local_backend: bool,
) -> tauri::Result<tauri::tray::TrayIcon> {
    let node = MenuItem::with_id(
        app,
        "node",
        format!("Node: {}", resolution.config.node_name),
        false,
        None::<&str>,
    )?;
    let liveness = MenuItem::with_id(app, "liveness", "Basalt: …", false, None::<&str>)?;
    let separator = PredefinedMenuItem::separator(app)?;
    let show = MenuItem::with_id(app, "show", "Show", true, None::<&str>)?;
    let settings = MenuItem::with_id(app, "settings", "Settings…", true, None::<&str>)?;
    let autostart = CheckMenuItem::with_id(
        app,
        "autostart",
        "Start at login",
        true,
        app.autolaunch().is_enabled().unwrap_or(false),
        None::<&str>,
    )?;
    let maintenance = CheckMenuItem::with_id(
        app,
        "maintenance",
        "Maintenance mode",
        true,
        false,
        None::<&str>,
    )?;
    let quit = MenuItem::with_id(app, "quit", "Quit", true, None::<&str>)?;
    let mut items: Vec<&dyn IsMenuItem<tauri::Wry>> =
        vec![&node, &liveness, &separator, &show, &settings, &autostart];
    if local_backend {
        items.push(&maintenance);
    }
    items.push(&quit);
    let menu = Menu::with_items(app, &items)?;
    let mut builder = tauri::tray::TrayIconBuilder::new()
        .menu(&menu)
        .tooltip(tray_tooltip(&resolution))
        .on_menu_event(|app, event| match event.id().as_ref() {
            "show" => show_main(app),
            "settings" => open_settings(app),
            "autostart" => toggle_autostart(app),
            "maintenance" => toggle_maintenance(app),
            "quit" => app.exit(0),
            _ => {}
        });
    if let Some(icon) = app.default_window_icon() {
        builder = builder.icon(icon.clone());
    } else {
        tracing::warn!("no window icon embedded — tray icon unset");
    }
    app.manage(TrayChrome {
        node,
        liveness: liveness.clone(),
        autostart: autostart.clone(),
        maintenance: maintenance.clone(),
    });
    builder.build(app.handle())
}

fn toggle_autostart(app: &tauri::AppHandle) {
    let manager = app.autolaunch();
    let enabled = manager.is_enabled().unwrap_or(false);
    let result = if enabled {
        manager.disable()
    } else {
        manager.enable()
    };
    match result {
        Ok(()) => {
            let _ = app.state::<TrayChrome>().autostart.set_checked(!enabled);
        }
        Err(e) => tracing::warn!("start-at-login toggle failed: {e}"),
    }
}

fn toggle_maintenance(app: &tauri::AppHandle) {
    let flag = app.state::<Arc<AtomicBool>>();
    let now = !flag.load(Ordering::Relaxed);
    flag.store(now, Ordering::Relaxed);
    let _ = app.state::<TrayChrome>().maintenance.set_checked(now);
    tracing::info!("maintenance mode toggled: {now}");
}

fn tray_tooltip(resolution: &config::Resolution) -> String {
    let warning = if resolution.non_loopback_host {
        format!(
            " · warning: dashboard exposed on {}:{} (HTTP Basic required)",
            resolution.config.host, resolution.config.port
        )
    } else {
        String::new()
    };
    format!(
        "home-lab-monitor — {}{warning}",
        resolution.config.node_name
    )
}

fn spawn_tray_updates(app: tauri::AppHandle) {
    std::thread::spawn(move || {
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(1)))
            .build()
            .into();
        loop {
            std::thread::sleep(Duration::from_secs(TRAY_REFRESH_S));
            let chrome = app.state::<TrayChrome>();
            let Ok(resolution) = config::load(&app.state::<ShellState>().flags) else {
                continue;
            };
            let _ = chrome
                .node
                .set_text(format!("Node: {}", resolution.config.node_name));
            let url = format!(
                "{}/api/snapshot",
                shell::window_url(&resolution.config.host, resolution.config.port)
            );
            let text = agent
                .get(&url)
                .call()
                .and_then(|mut resp| resp.body_mut().read_to_string())
                .ok()
                .and_then(|body| serde_json::from_str::<Value>(&body).ok())
                .and_then(|snapshot| snapshot.get("monitor").cloned())
                .map_or_else(
                    || "Basalt: …".to_string(),
                    |monitor| liveness_text(&monitor),
                );
            let _ = chrome.liveness.set_text(text);
            if let Ok(enabled) = app.autolaunch().is_enabled() {
                let _ = chrome.autostart.set_checked(enabled);
            }
        }
    });
}

fn show_main(app: &tauri::AppHandle) {
    if let Some(window) = app.get_webview_window(WINDOW_LABEL) {
        let _ = window.show();
        let _ = window.set_focus();
    }
}

fn engines_json(engines: &[config::EngineEntry]) -> Value {
    json!(
        engines
            .iter()
            .map(|e| json!({"id": e.id, "url": e.url}))
            .collect::<Vec<_>>()
    )
}

#[tauri::command]
fn wizard_initial(app: tauri::AppHandle) -> Result<Value, String> {
    let resolution = config::load(&app.state::<ShellState>().flags)?;
    let autostart = app.autolaunch().is_enabled().map_err(|e| e.to_string())?;
    Ok(json!({
        "engines": engines_json(&resolution.config.engines),
        "engineIds": collector::ENGINES,
        "nodeName": resolution.config.node_name,
        "autostart": autostart,
    }))
}

#[tauri::command]
fn wizard_test(app: tauri::AppHandle, engine_id: &str, url: &str) -> Result<(), String> {
    let url = url.trim();
    if url.is_empty() {
        return Err("Engine URL is empty".into());
    }
    let Some(path) = collector::liveness_path(engine_id) else {
        return Err(format!("unknown engine \"{engine_id}\""));
    };
    let timeout_s = config::load(&app.state::<ShellState>().flags)?
        .config
        .http_timeout_s;
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs_f64(timeout_s)))
        .build()
        .into();
    let probe = format!("{}{}", url.trim_end_matches('/'), path);
    agent
        .get(&probe)
        .call()
        .map(|_| ())
        .map_err(|e| format!("{probe}: {e}"))
}

#[tauri::command]
fn wizard_finish(
    app: tauri::AppHandle,
    engines: Option<Vec<config::EngineInput>>,
    node_name: Option<String>,
    autostart: bool,
) -> Result<(), String> {
    let flags = app.state::<ShellState>().flags.clone();
    let resolution = config::load(&flags)?;
    let entries = match engines.as_deref() {
        Some(inputs) if !inputs.is_empty() => config::validate_engines(inputs)?,
        _ => resolution.config.engines.clone(),
    };
    let node = trimmed_answer(node_name).unwrap_or_else(|| resolution.config.node_name.clone());

    let path = config::config_file_path().ok_or("no config directory on this platform")?;
    config::save_general(&path, &entries, &node)?;
    if autostart {
        app.autolaunch().enable().map_err(|e| e.to_string())?;
    }

    let resolution = config::load(&flags)?;
    let cfg = &resolution.config;
    if cfg.port == 0 {
        return Err("--port 0 is headless-only; the desktop shell needs a fixed port".into());
    }
    match shell::probe(&cfg.host, cfg.port) {
        Ok(shell::InstanceMode::Owner) => {
            let hub_ctx = app.state::<Arc<hub::HubContext>>().inner().clone();
            let delivery = app.state::<Arc<delivery::Delivery>>().inner();
            start_backend(cfg, &hub_ctx, delivery).map_err(|e| e.to_string())?
        }
        Ok(shell::InstanceMode::Attach) => tracing::info!(
            "home-lab-monitor: {}:{} held by a running monitor — attaching",
            cfg.host,
            cfg.port
        ),
        Err(e) => return Err(format!("port probe failed: {e}")),
    }
    open_dashboard(&app, &resolution).map_err(|e| e.to_string())?;
    if let Some(wizard) = app.get_webview_window(WIZARD_LABEL) {
        let _ = wizard.destroy();
    }
    Ok(())
}

fn trimmed_answer(value: Option<String>) -> Option<String> {
    value
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

#[tauri::command]
fn settings_load(app: tauri::AppHandle) -> Result<Value, String> {
    let resolution = config::load(&app.state::<ShellState>().flags)?;
    let cfg = &resolution.config;
    let stamped = store::stamped_node_name(&cfg.db_path).map_err(|e| e.to_string())?;
    let autostart = app.autolaunch().is_enabled().map_err(|e| e.to_string())?;
    let warnings: Vec<&str> = resolution
        .warnings
        .iter()
        .map(String::as_str)
        .filter(|w| !w.starts_with("host "))
        .collect();
    Ok(json!({
        "engines": engines_json(&cfg.engines),
        "engineIds": collector::ENGINES,
        "warnings": warnings,
        "nodeName": stamped.clone().unwrap_or_else(|| cfg.node_name.clone()),
        "nodeLocked": stamped.is_some(),
        "autostart": autostart,
        "nonLoopback": resolution.non_loopback_host,
        "exposedTarget": format!("{}:{}", cfg.host, cfg.port),
    }))
}

#[tauri::command]
fn settings_save(
    app: tauri::AppHandle,
    engines: Vec<config::EngineInput>,
    node_name: &str,
) -> Result<(), String> {
    let node = node_name.trim();
    if node.is_empty() {
        return Err("Node name is empty".into());
    }
    let entries = config::validate_engines(&engines)?;
    let resolution = config::load(&app.state::<ShellState>().flags)?;
    let stamped =
        store::stamped_node_name(&resolution.config.db_path).map_err(|e| e.to_string())?;
    if stamped.is_some() && node != resolution.config.node_name.trim() {
        return Err("Node name is locked once stamped into the database".into());
    }
    let path = config::config_file_path().ok_or("no config directory on this platform")?;
    config::save_general(&path, &entries, node)
}

#[tauri::command]
fn settings_set_autostart(app: tauri::AppHandle, enabled: bool) -> Result<(), String> {
    let manager = app.autolaunch();
    if enabled {
        manager.enable().map_err(|e| e.to_string())
    } else {
        manager.disable().map_err(|e| e.to_string())
    }
}

#[tauri::command]
fn pairing_list(app: tauri::AppHandle) -> Result<Value, String> {
    let hub = app.state::<Arc<hub::HubContext>>().inner().clone();
    let tokens = hub
        .registry()
        .records()
        .map_err(|e| e.to_string())?
        .into_iter()
        .map(|r| json!({ "token": r.token.expose(), "node": r.node }))
        .collect::<Vec<_>>();
    Ok(json!({ "tokens": tokens }))
}

#[tauri::command]
fn pairing_mint(app: tauri::AppHandle) -> Result<Value, String> {
    let hub = app.state::<Arc<hub::HubContext>>().inner().clone();
    Ok(json!({ "token": hub.registry().mint().map_err(|e| e.to_string())?.expose() }))
}

fn liveness_text(monitor: &serde_json::Value) -> String {
    const MAX_ERROR_CHARS: usize = 60;
    if monitor.get("up").and_then(serde_json::Value::as_bool) == Some(true) {
        return match monitor.get("age_s").and_then(serde_json::Value::as_f64) {
            Some(age) => format!("Basalt: up · {age:.0}s ago"),
            None => "Basalt: up".to_string(),
        };
    }
    if let Some(error) = monitor.get("error").and_then(serde_json::Value::as_str) {
        let count = error.chars().count();
        let mut text: String = error.chars().take(MAX_ERROR_CHARS).collect();
        if count > MAX_ERROR_CHARS {
            text.push('…');
        }
        return format!("Basalt: down — {text}");
    }
    "Basalt: …".to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn liveness_text_reports_up_with_age() {
        let m = json!({"up": true, "age_s": 2.4, "error": null});
        assert_eq!(liveness_text(&m), "Basalt: up · 2s ago");
    }

    #[test]
    fn liveness_text_reports_up_without_age() {
        let m = json!({"up": true, "age_s": null, "error": null});
        assert_eq!(liveness_text(&m), "Basalt: up");
    }

    #[test]
    fn liveness_text_reports_down_with_error() {
        let m = json!({"up": false, "age_s": null, "error": "connection refused"});
        assert_eq!(liveness_text(&m), "Basalt: down — connection refused");
    }

    #[test]
    fn liveness_text_reports_waiting_before_first_pass() {
        let m = json!({"up": false, "age_s": null, "error": null});
        assert_eq!(liveness_text(&m), "Basalt: …");
    }

    #[test]
    fn liveness_text_truncates_long_errors() {
        let m = json!({"up": false, "error": "x".repeat(100)});
        let t = liveness_text(&m);
        assert!(t.starts_with("Basalt: down — "));
        assert!(t.ends_with('…'));
        assert!(t.chars().count() <= 80);
    }

    #[test]
    fn tray_tooltip_names_node_and_warns_only_on_exposure() {
        let defaults = config::Defaults {
            db_path: "/tmp/monitor.db".into(),
            node_name: "lab-node".into(),
        };
        let quiet = config::resolve(None, &config::Flags::default(), &defaults).expect("resolve");
        assert_eq!(tray_tooltip(&quiet), "home-lab-monitor — lab-node");
        let exposed = config::resolve(
            Some("host = \"0.0.0.0\""),
            &config::Flags::default(),
            &defaults,
        )
        .expect("resolve");
        assert!(exposed.non_loopback_host);
        assert!(
            tray_tooltip(&exposed)
                .contains("warning: dashboard exposed on 0.0.0.0:8090 (HTTP Basic required)")
        );
    }
}
