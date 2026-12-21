//! Resident desktop shell (ticket #18, spec #13 "Serving and
//! residency"): owner/attach startup probe, Tauri v2 window on the
//! in-process dashboard, tray menu, hide-on-close, and single-instance
//! handoff. API shapes verified by the #12 footprint spike.

use std::sync::Arc;

use home_lab_monitor::{collector, config, server, shell, store};
use tauri::menu::{Menu, MenuItem};
use tauri::{Manager, WebviewUrl, WebviewWindowBuilder, WindowEvent};

/// Window label — the single-instance handoff and tray "Show" target it.
const WINDOW_LABEL: &str = "main";

/// Start the resident shell: probe the configured port (the owner/
/// attach lock), start the backend in owner mode, then run the Tauri
/// app — window, tray, single-instance handoff.
pub fn run(flags: &config::Flags) -> Result<(), Box<dyn std::error::Error>> {
    let resolution = config::load(flags);
    for warning in &resolution.warnings {
        tracing::warn!("{warning}");
    }
    let cfg = &resolution.config;

    // Port 0 (ephemeral bind) gives the probe no stable lock and the
    // window no stable URL — the desktop shell needs a fixed port.
    if cfg.port == 0 {
        return Err("--port 0 is headless-only; the desktop shell needs a fixed port".into());
    }

    match shell::probe(&cfg.host, cfg.port)? {
        shell::InstanceMode::Owner => start_backend(cfg)?,
        shell::InstanceMode::Attach => tracing::info!(
            "home-lab-monitor: {}:{} held by a running monitor — attaching",
            cfg.host,
            cfg.port
        ),
    }

    let url: tauri::Url = shell::window_url(&cfg.host, cfg.port).parse()?;

    tauri::Builder::default()
        // Single-instance plugin registered first (spec #13): a second
        // launch hands off here instead of starting a competing monitor.
        .plugin(tauri_plugin_single_instance::init(|app, _argv, _cwd| {
            show_main(app);
        }))
        .setup(move |app| {
            let window =
                WebviewWindowBuilder::new(app, WINDOW_LABEL, WebviewUrl::External(url.clone()))
                    .title("home-lab-monitor")
                    .inner_size(1280.0, 860.0)
                    .build()?;
            // Close ≠ quit (spec #13): hiding keeps poller and server
            // alive, so history never gaps when the dashboard is closed.
            let win = window.clone();
            window.on_window_event(move |event| {
                if let WindowEvent::CloseRequested { api, .. } = event {
                    api.prevent_close();
                    // A failed hide is non-fatal: the app stays resident
                    // either way, the window simply remains visible.
                    let _ = win.hide();
                }
            });
            let tray = build_tray(app)?;
            // The tray lives as long as its handle: dropping the
            // TrayIcon removes the icon, so manage keeps it alive for
            // the app's lifetime.
            app.manage(tray);
            Ok(())
        })
        .run(tauri::generate_context!())?;
    Ok(())
}

/// Owner mode: open the store and run poller + in-process server
/// exactly like the headless CLI — one serving path for both modes
/// (spec #13). A bind failure stays a hard error.
fn start_backend(cfg: &config::Config) -> Result<(), Box<dyn std::error::Error>> {
    let store = Arc::new(store::Store::open(&cfg.db_path, &cfg.node_name)?);
    let engine = collector::create(&cfg.engine, &cfg.basalt_url, cfg.http_timeout_s)?;
    let poller = Arc::new(collector::Poller::new(
        engine,
        Arc::clone(&store),
        cfg.tick_s,
    ));

    let poller_thread = Arc::clone(&poller);
    std::thread::spawn(move || poller_thread.run());

    let server = server::Server::bind(&cfg.host, cfg.port, store, poller)?;
    tracing::info!(
        "home-lab-monitor: owner mode — dashboard at {} · Basalt {} · tick {}s · db {}",
        shell::window_url(&cfg.host, cfg.port),
        cfg.basalt_url,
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

/// Tray icon with Show/Quit menu (spec #13). Linux shows the tray icon
/// only when a menu is set — the menu is set on every platform.
fn build_tray(app: &tauri::App) -> tauri::Result<tauri::tray::TrayIcon> {
    let show = MenuItem::with_id(app, "show", "Show", true, None::<&str>)?;
    let quit = MenuItem::with_id(app, "quit", "Quit", true, None::<&str>)?;
    let menu = Menu::with_items(app, &[&show, &quit])?;
    let mut builder = tauri::tray::TrayIconBuilder::new()
        .menu(&menu)
        .on_menu_event(|app, event| match event.id().as_ref() {
            "show" => show_main(app),
            "quit" => app.exit(0),
            _ => {}
        });
    if let Some(icon) = app.default_window_icon() {
        builder = builder.icon(icon.clone());
    } else {
        // Packaging wires the bundle icons; without one the tray still
        // builds and the menu remains the visibility path.
        tracing::warn!("no window icon embedded — tray icon unset");
    }
    builder.build(app.handle())
}

/// Show and focus the main window: the single-instance handoff target
/// and the tray "Show" action (spec #13).
fn show_main(app: &tauri::AppHandle) {
    if let Some(window) = app.get_webview_window(WINDOW_LABEL) {
        // Failures are non-fatal: the window may already be gone.
        let _ = window.show();
        let _ = window.set_focus();
    }
}
