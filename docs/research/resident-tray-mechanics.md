# Resident tray, autostart, and single-instance mechanics

Research for the desktop-app wayfinder (issue #5). How a resident tray app behaves
per platform, and what each candidate shell (Tauri, Wails, pywebview) provides.
Companion notes: the shell-by-shell comparison lives in the parallel
`research/` ticket for shell frameworks; this file is the per-platform mechanics.

Status of the candidates as of 2026-12-20:

| Shell     | Stable                            | Tray built in                                                                                                                                                                                                         | Autostart built in                 | Single instance built in                        |
| --------- | --------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------- | ----------------------------------------------- |
| Tauri v2  | current                           | yes (`tray-icon` feature)                                                                                                                                                                                             | yes (plugin → `auto-launch` crate) | yes (plugin)                                    |
| Wails v2  | 2.17.1 (Nov 2026)                 | **no** — `pkg/menu.TrayMenu` exists but is unwired; request [#4990](https://github.com/wailsapp/wails/issues/4990) auto-closed stale, [discussion #4514](https://github.com/wailsapp/wails/discussions/4514) confirms | no                                 | yes (`options.SingleInstanceLock`)              |
| Wails v3  | 3.0.0 GA Oct 2026; 3.1.0 Nov 2026 | yes (all 3 OSes)                                                                                                                                                                                                      | yes (`AutostartManager`)           | yes (`SingleInstanceOptions`)                   |
| pywebview | 6.2.1 (Apr 2026)                  | **no** — pair with [pystray](https://github.com/moses-palmer/pystray)                                                                                                                                                 | no                                 | only in unreleased 7.0 (`single_instance=True`) |

## 1. Tray icon + menu APIs

### Underlying platform mechanics (all shells sit on these)

- **Windows**: the shell notification area via `Shell_NotifyIcon` (icon + right-click
  context menu). The [tray-icon crate](https://docs.rs/tray-icon/latest/tray_icon/)
  (which Tauri wraps) notes an event loop must be running on the thread that creates
  the icon. Double-click events are Windows-only in Tauri's `TrayIconEvent`
  ([tauri/src/tray.rs](https://github.com/tauri-apps/tauri/blob/dev/crates/tauri/src/tray.rs)).
- **macOS**: `NSStatusItem` in the menu bar. Tauri supports template icons
  (`icon_templated` / `icon_as_template`, builder docs) that auto-invert for light/dark
  mode. tray-icon requires the icon be created on the main thread with the event loop
  already running ([tray-icon crate docs](https://docs.rs/tray-icon/latest/tray_icon/)).
- **Linux**: no single "tray API". Three host technologies exist:
  1. **StatusNotifierItem (SNI / KStatusNotifierItem / AppIndicator)** — a D-Bus
     protocol; this is what modern DEs use. KDE Plasma hosts it natively.
  2. **Legacy XEmbed system tray** — effectively dead; GNOME Shell does not host it
     at all, and pystray's docs note a GNOME session needs a third-party plugin for
     legacy tray icons ([pystray usage docs](https://github.com/moses-palmer/pystray/blob/master/docs/usage.rst)).
  3. **Desktop-specific hosts** — irrelevant if you speak SNI.
     Because SNI is D-Bus based it also works under Wayland (unlike XEmbed).
     GNOME (vanilla Fedora etc.) needs the "AppIndicator and KStatusNotifierItem
     Support" extension to display SNI icons; Ubuntu ships appindicator support out of
     the box. System-library dependency on the GTK/AppIndicator route:
     `libayatana-appindicator` (or `libappindicator`) + GTK
     ([tray-icon crate docs](https://docs.rs/tray-icon/latest/tray_icon/),
     [pystray FAQ](https://github.com/moses-palmer/pystray/blob/master/docs/faq.rst)).

### Tauri v2

- Enable with the crate feature: `tauri = { version = "2", features = ["tray-icon"] }`
  ([System Tray guide](https://v2.tauri.app/learn/system-tray/)).
- `TrayIconBuilder` (Rust) / `TrayIcon.new` (JS): icon, tooltip, title, menu,
  click/menu event handlers. Menu via the `menu`/`muda` types; `on_menu_event` for
  item clicks — the official quit pattern is `"quit" => app.exit(0)`
  ([guide](https://v2.tauri.app/learn/system-tray/)).
- Per-platform quirks, from Tauri's own
  [tray.rs doc comments](https://github.com/tauri-apps/tauri/blob/dev/crates/tauri/src/tray.rs):
  - **Linux**: the icon sometimes is invisible unless a menu is set (an empty menu
    suffices). Once a menu is set it cannot be removed or replaced (content can be
    changed). Tray icon mouse events (click/double-click/hover) are **unsupported by
    default**; with the `linux-ksni` feature, `Click` is emitted for left/middle
    button-up (right-click still only shows the context menu).
  - **macOS**: template-icon support; icon must be built on the main thread (tray-icon
    constraint above).
  - **Windows**: double-click events available; event-loop-on-thread constraint.
- Linux backend choice (GTK+libappindicator vs pure-D-Bus KSNI) is a tray-icon crate
  feature decision; both are documented in the crate README.

### Wails

- **v2 (stable): no system tray.** The official
  [v2→v3 migration guide](https://wails.io/migration/v2-to-v3) states tray is
  "Not available in v2"; a `pkg/menu.TrayMenu` type exists but no frontend wires
  it up. Feature request [#4990](https://github.com/wailsapp/wails/issues/4990)
  was auto-closed stale (Apr 2026, unimplemented); community
  [discussion #4514](https://github.com/wailsapp/wails/discussions/4514) notes the
  usual workaround (`getlantern/systray`) hits objc linking conflicts on macOS.
  A resident-tray requirement effectively rules out Wails v2.
- **v3 (GA since 3.0.0, Oct 2026): first-class tray.** `app.SystemTray.New()` with
  `SetIcon` / `SetTemplateIcon` / `SetDarkModeIcon`, label/tooltip, menus with
  checkbox/radio/submenu items, `OnClick`/`OnRightClick` handlers, and
  `AttachWindow(window)` for automatic show/hide toggling near the tray icon
  ([System Tray Menus](https://wails.io/features/menus/systray/),
  [Manager API](https://wails.io/concepts/manager-api)). Icon size guidance per OS
  is documented there (Windows 16–32px PNG/ICO; macOS 18–22px template; Linux
  22–48px PNG/SVG, "varies by DE").
- Linux implementation is a **pure-D-Bus StatusNotifierItem** stack (godbus,
  `StatusNotifierItem`/`StatusNotifierMenu` object paths, derived from fyne-io/systray)
  — no GTK dependency
  ([v3/pkg/application/systemtray_linux.go](https://github.com/wailsapp/wails/blob/master/v3/pkg/application/systemtray_linux.go)).
  macOS uses NSStatusItem (`systemtray_darwin.m`), Windows the Win32 notification area.

### pywebview (+ pystray)

- pywebview has **no tray API**. The documented pattern is to run
  [pystray](https://github.com/moses-palmer/pystray) alongside it
  ([official example](https://github.com/r0x0r/pywebview/blob/master/examples/pystray_icon.py)).
- pystray status: 0.19.5 (last release Sep 2023), LGPL-3.0. Runtime dep: Pillow;
  platform extras: `pyobjc-framework-Quartz` (macOS), `python-xlib` (Linux)
  ([setup.py](https://github.com/moses-palmer/pystray/blob/master/setup.py)).
- pystray backends ([usage docs](https://github.com/moses-palmer/pystray/blob/master/docs/usage.rst)):
  - macOS: `darwin` (default, PyObjC/NSStatusItem, all features).
  - Windows: `win32` (default, ctypes → `Shell_NotifyIcon`, all features).
  - Linux: prefers `appindicator` (needs PyGObject + libayatana-appindicator;
    icon "guaranteed to be displayed" if the DE supports it), then `gtk`
    (needs GNOME extension for visibility), then `xorg` fallback (**no menus**,
    default action only). `PYSTRAY_BACKEND` env var overrides selection.
- **Threading constraint**: `Icon.run()` is blocking and must run on the _main_
  thread on macOS (needs the app runloop); on Windows a non-main thread is safe.
  pywebview's GUI loop also wants the main thread, so the official example runs
  pywebview in a separate **process** (`multiprocessing`, spawn context on macOS)
  with pystray on the main thread, or uses `run_detached()` when the host
  framework shares the mainloop type
  ([FAQ](https://github.com/moses-palmer/pystray/blob/master/docs/faq.rst)).
  For a frozen desktop app this two-process split is real extra machinery.
- pywebview window controls for tray-resident behaviour: `window.hide()` /
  `window.show()`, `window.events.closing` (return `False` to cancel),
  `webview.events.quitting` (return `False` to cancel; fired on last-window close,
  `destroy()`, and macOS Cmd+Q)
  ([API docs](https://github.com/r0x0r/pywebview/blob/master/docs/api/README.md)).

## 2. Start-at-login, per platform

### Linux

Two mechanisms; they solve different problems.

**(a) XDG autostart** — [Desktop Application Autostart spec](https://specifications.freedesktop.org/autostart/latest/):
a `.desktop` file in `~/.config/autostart/` (user) or `/etc/xdg/autostart/`
(system) is launched by the DE after login. `Hidden=true` in a user file overrides a
system file of the same name; `OnlyShowIn`/`NotShowIn` scope to DEs; `TryExec`
skips launch when the binary is missing. The session is fully up when it runs:
`DISPLAY`/`WAYLAND_DISPLAY`, session D-Bus, and the tray host are available —
which is exactly what a tray app needs.

**(b) systemd user service** — the item currently sketched in
[`docs/future-work.md`](../docs/future-work.md): a unit in
`~/.config/systemd/user/`, `WantedBy=default.target`, started by the per-user
manager `user@UID.service` at login
([user@.service(5)](https://www.freedesktop.org/software/systemd/man/257/user@.service.html);
`systemctl --user enable --now local-llm-monitor.service`). `loginctl enable-linger`
would start it at boot without login — not wanted for a tray app (a tray icon needs
a desktop session anyway); linger matters only for the headless-collector variant.
Trade-offs vs XDG autostart:

- Wins: `Restart=on-failure` + `RestartSec`, journald logs, `systemctl --user status`,
  works with no DE at all (pure headless collector).
- Losses for a **GUI** app: the user manager does not inherit the session's
  `DISPLAY`/`WAYLAND_DISPLAY`/`XDG_CURRENT_DESKTOP`, so a windowed app started as a
  user service needs environment import (`systemctl --user import-environment`) or
  explicit `Environment=`; and the service can start before the tray host has
  registered (SNI handles late watchers, but X11-era hosts do not).
- The `auto-launch` crate (behind Tauri's autostart plugin) implements **both**:
  `LinuxLaunchMode::XdgAutostart` (default — writes
  `~/.config/autostart/<app>.desktop` with `Exec`, `StartupNotify=false`,
  `Terminal=false`) and `LinuxLaunchMode::Systemd` (writes
  `~/.config/systemd/user/<app>.service` with `Restart=on-failure`,
  `RestartSec=10`, `WantedBy=default.target`, then runs `systemctl --user enable`)
  ([linux.rs](https://github.com/zzzgydi/auto-launch/blob/master/src/linux.rs)).

**Retiring `docs/future-work.md`**: once the desktop app ships its own start-at-login
toggle, the manual "systemd user service" TODO there is subsumed — the app writes
the same artefact (XDG entry and/or unit) on the user's behalf. The headless-only
use case in that item ("run the monitor at login so history never gaps") remains
served by the CLI + either mechanism. (This file does not edit `future-work.md`;
flag it for the ticket that lands autostart.)

**Recommendation for this app**: XDG autostart as the default for the tray GUI
(matches Wails v3 and auto-launch defaults; full session environment; tray host
already up). Offer the systemd unit only if/when a headless collector service is a
feature.

### macOS

- **SMAppService** (macOS 13+): `SMAppService.mainApp.register()/unregister()`
  registers the app bundle as a login item; registration is "subject to user
  approval" (System Settings → Login Items; `status` can be `requiresApproval`)
  ([Apple docs](https://developer.apple.com/documentation/servicemanagement/smappservice)).
  No Developer ID or notarization requirement is documented — fine for unsigned
  GitHub Releases (Gatekeeper quarantine still applies to the first launch of the
  app itself, not to the registration).
- **LaunchAgent plist** (all macOS versions): `~/Library/LaunchAgents/<name>.plist`
  with `RunAtLoad`, `ProgramArguments`, `AssociatedBundleIdentifiers`. This is the
  `auto-launch` default (`MacOSLaunchMode::LaunchAgent`) and Wails v3's fallback for
  older/unbundled builds. It **can pass arguments** (e.g. `--minimized`);
  SMAppService cannot (Wails PR
  [#6708](https://github.com/wailsapp/wails/pull/6708) documents that
  `AutostartOptions.Arguments` is dropped on the SMAppService path).
- **AppleScript login items** (`System Events`): legacy; triggers a TCC automation
  prompt; only `--hidden`/`--minimized` args are valid (auto-launch docs).
- Tray-only app (no Dock icon): `LSUIElement=true` in Info.plist /
  `NSApplication.setActivationPolicy(.accessory)`
  ([LSUIElement](https://developer.apple.com/documentation/bundleresources/information-property-list/lsuielement),
  [accessory policy](https://developer.apple.com/documentation/appkit/nsapplication/activationpolicy-swift.enum/accessory)).
  Tauri: `app.set_activation_policy(tauri::ActivationPolicy::Accessory)`
  ([discussion #6038](https://github.com/tauri-apps/tauri/discussions/6038));
  re-show the window on Dock reopen (`ApplicationShouldHandleReopen` event in
  Wails v3).

### Windows

- **Run key** (recommended): a string value under
  `HKCU\Software\Microsoft\Windows\CurrentVersion\Run` (per-user, no admin) or
  `HKLM\...\Run` (all users, admin). Value name = app name, data = command line
  (≤260 chars per [Microsoft](https://learn.microsoft.com/en-us/windows/win32/setupapi/run-and-runonce-registry-keys));
  launch order between Run entries is indeterminate and the system **may delay**
  Run/Startup-group launches to protect foreground experience.
- **Task Manager state quirk**: the StartupApproved run state lives in
  `HKCU\Software\Microsoft\Windows\CurrentVersion\Explorer\StartupApproved\Run`;
  auto-launch writes the 12-byte "enabled" blob there so Task Manager/Settings show
  the entry as enabled rather than its default state
  ([windows.rs](https://github.com/zzzgydi/auto-launch/blob/master/src/windows.rs)).
- **Startup folder** (`shell:startup` →
  `%APPDATA%\Microsoft\Windows\Start Menu\Programs\Startup`): drop a `.lnk`;
  same delay semantics; user-visible and easy to remove manually.
- auto-launch `WindowsEnableMode`: `Dynamic` (try HKLM, fall back to HKCU on
  access-denied), `CurrentUser`, `System`. For a per-user tray app, `CurrentUser`
  (what Wails v3 does) is the right default.

### What each shell provides

|           | Linux                                                                 | macOS                                                                                                                                           | Windows                                   |
| --------- | --------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------- |
| Tauri v2  | `tauri-plugin-autostart` (auto-launch: XDG default, systemd optional) | LaunchAgent default; AppleScript selectable (the underlying auto-launch crate also has an SMAppService mode, but the plugin does not expose it) | Run key; Dynamic/CurrentUser/System modes |
| Wails v3  | XDG `.desktop` only (no systemd mode)                                 | SMAppService (13+, bundled) else LaunchAgent plist; args dropped on SMAppService path                                                           | HKCU Run key                              |
| Wails v2  | —                                                                     | —                                                                                                                                               | —                                         |
| pywebview | DIY (write `.desktop`/unit yourself)                                  | DIY                                                                                                                                             | DIY                                       |

Wails documents that registration "**takes effect on the next login**, not
immediately" ([autostart_manager.go](https://github.com/wailsapp/wails/blob/master/v3/pkg/application/autostart_manager.go));
the Run-key/`.desktop`/LaunchAgent mechanisms are read at login by definition.
Query state via `is_enabled`/`IsEnabled`/`Status` and surface it as a tray-menu
checkbox.

## 3. Single-instance lock patterns

Per-platform primitives (what the shells actually use):

- **Windows**: named mutex (`CreateMutex`) for the lock; the standard handoff is a
  broadcast message to a hidden message window (`SendMessageToWindow`) carrying the
  second launch's args. Used by Wails v3
  ([single_instance_windows.go](https://github.com/wailsapp/wails/blob/master/v3/pkg/application/single_instance_windows.go))
  and by Tauri's plugin ("the named mutex on Windows",
  [plugin source](https://github.com/tauri-apps/plugins-workspace/blob/v2/plugins/single-instance/src/lib.rs)).
  pywebview 7.0 uses a **named pipe** instead
  ([instance.py](https://github.com/r0x0r/pywebview/blob/master/webview/instance.py)).
- **Linux**: **D-Bus name ownership** — first instance claims e.g.
  `org.<appid>.SingleInstance`; a second launch fails to claim, then calls a method
  on the owner to hand over args, and exits (Tauri plugin; Wails v3 godbus
  [single_instance_linux.go](https://github.com/wailsapp/wails/blob/master/v3/pkg/application/single_instance_linux.go);
  Wails runs _without_ single-instance rather than exiting if no session bus is
  reachable). pywebview 7.0 uses a **Unix socket + `flock` lockfile** next to it
  (stale sockets from crashed instances are replaced because the OS drops the lock).
  Tauri's D-Bus route needs snap/flatpak manifest permissions
  ([plugin docs](https://v2.tauri.app/plugin/single-instance/)) — not a concern for
  direct GitHub Release binaries.
- **macOS**: no OS-level single-instance primitive; everyone fakes it. Tauri: Unix
  socket. Wails v3: `flock` on `$TMPDIR/<uniqueID>.lock`
  ([single_instance_darwin_shared.go](https://github.com/wailsapp/wails/blob/master/v3/pkg/application/single_instance_darwin_shared.go)).
  pywebview 7.0: Unix socket + lockfile (same as Linux).
- **Portable Python DIY**: `flock` on a lockfile in the temp dir is the simplest
  cross-platform pattern (released automatically when the process dies — no stale
  locks); a bound TCP port works too (see §5).

Shell support:

- **Tauri v2**: `tauri-plugin-single-instance` (register it **first** among
  plugins). The second instance never reaches `run()`; it hands args + cwd to the
  first instance's callback and exits — perfect for "focus the existing window /
  re-show the hidden one".
- **Wails v3**: `application.Options.SingleInstance` (`UniqueID`,
  `OnSecondInstanceLaunch(data)`, optional `AdditionalData` map, `ExitCode`,
  optional AES-256-GCM encryption of the handoff)
  ([single_instance.go](https://github.com/wailsapp/wails/blob/master/v3/pkg/application/single_instance.go)).
- **Wails v2**: `options.SingleInstanceLock` (`UniqueId` +
  `OnSecondInstanceLaunch`) with per-OS internals (Linux: D-Bus
  `org.wails_app_<id>.SingleInstance`; darwin/windows: their own handlers)
  ([v2/pkg/options/options.go](https://github.com/wailsapp/wails/blob/master/v2/pkg/options/options.go)).
- **pywebview**: stable 6.2.1 has **none**; `single_instance=True` +
  `webview.events.started` handoff + `has_running_instance()` exist only on
  master/unreleased 7.0 ([changelog](https://github.com/r0x0r/pywebview/blob/master/docs/CHANGELOG.md)).
  Identification is by executable/main-script path + username (per-user).

## 4. Window close ≠ quit; quit from tray; Basalt down at startup

### Close ≠ quit, per shell

- **Tauri v2**: by default the app **exits when all windows are destroyed**
  ([issue #13511](https://github.com/tauri-apps/tauri/issues/13511), open). The
  canonical resident-tray pattern: intercept `WindowEvent::CloseRequested`,
  `api.prevent_close()`, `window.hide()`; tray click/menu re-shows; the hacky
  alternative (`RunEvent::ExitRequested` → `prevent_exit()`) blocks normal kills
  and is discouraged in that issue. On macOS the process additionally stays alive
  natively when the last window closes ([discussion #2684](https://github.com/tauri-apps/tauri/discussions/2684)).
- **Wails v3**: first-class. `ShouldQuit` callback (return `false` to cancel; fired
  on last-window close, Cmd+Q, Alt+F4, `app.Quit()`), a
  `DisableQuitOnLastWindowClosed` option, per-window `WindowClosing` hook with
  `e.Cancel()` + `window.Hide()`, and `Mac.ApplicationShouldTerminateAfterLastWindowClosed: false`
  ([lifecycle docs](https://wails.io/concepts/lifecycle/),
  [hide-window example](https://github.com/wailsapp/wails/blob/v3.0.0-alpha.74/v3/examples/hide-window/main.go)).
- **pywebview**: `window.events.closing` → return `False` to cancel the close, then
  `window.hide()`; `webview.events.quitting` → return `False` to cancel app quit.
  Tray "Quit" → `window.destroy()` (fires `closing`; guard with a flag) or let the
  last window close fire `quitting`. No app-level `quit()` API in stable.
- **macOS universal**: closing the last window must not terminate the app
  (Cocoa default behaviour; Wails/Tauri expose the switch). Re-show on Dock reopen
  when `LSUIElement`/accessory policy hides the Dock icon.

### Quit from tray menu

Universal pattern, supported everywhere: menu item "Quit" →
Tauri `app.exit(0)` / Wails `app.Quit()` / pystray callback → `icon.stop()` +
window destroy. Wails v3's tray menu even ships a checkbox-item idiom used for a
"Start at Login" toggle wired to the autostart manager
([systray docs](https://wails.io/features/menus/systray/)).

### Basalt unreachable at startup

**Already handled by the current code — the tray app inherits it.**
`Collector.run()` catches every per-tick exception, sets `basalt_up = False` and
`last_error`, and keeps retrying every tick; `/api/snapshot` exposes
`up`/`error`/`last_ok_at` ([collector.py](../local_llm_monitor/collector.py),
[server.py](../local_llm_monitor/server.py)). Connection-refused fails fast, so a
down Basalt costs ~nothing per tick. Tray-app requirements on top:

- Start the app **regardless** of Basalt reachability; never block or exit on it.
- Surface liveness in the tray (tooltip and/or icon variant: e.g. green/red dot),
  reading the same `up`/`error` state the dashboard uses.
- Keep polling while the window is closed (that is the whole point of resident mode).

## 5. Coexistence with the CLI/headless mode

`python -m local_llm_monitor` (via `run.sh`) must keep working unchanged; the
desktop app is additive. Mechanics to respect:

- **Port 8090 is the de-facto instance lock.** The monitor binds
  `127.0.0.1:8090` for its dashboard; a second binder fails with "address in use".
  The desktop app should probe the port at startup:
  - free → start collector + server + window as usual;
  - occupied → assume an existing monitor (desktop _or_ headless CLI) is running:
    open the window at `http://127.0.0.1:8090` and **do not** start a second
    collector/server. This also gives single-instance behaviour for free against
    the CLI, which the D-Bus/mutex locks cannot see.
- **SQLite shared DB**: WAL mode, `busy_timeout` 10s, one writer per process
  ([store.py](../local_llm_monitor/store.py)). Two collectors writing at 1 Hz would
  mostly survive the busy timeout but duplicate/gap ticks and waste work. The
  port-probe rule above keeps it to exactly one writer; headless users who keep
  running the CLI simply keep the history flowing (the future-work.md motivation).
- **Autostart must be opt-in** (tray-menu toggle), so headless users never get a
  surprise GUI at login. On Linux prefer the XDG entry; if a user wants the
  headless-only variant, that is the systemd-unit path from `future-work.md`.
- **Data location**: the packaged app cannot rely on the repo's `data/monitor.db`
  default (`PROJECT_ROOT/data`); installed apps need a per-platform data dir
  (XDG `~/.local/share`, `~/Library/Application Support`, `%LOCALAPPDATA%`).
  Flagged here for the packaging ticket; the default `--db` flag already supports
  pointing at the repo DB for developers.

## Sources

Primary: Tauri v2 docs (system tray, single-instance plugin, autostart plugin),
tauri `tray.rs`/plugin sources, tray-icon crate docs, `zzzgydi/auto-launch` sources
(linux.rs/macos.rs/windows.rs), Wails v3 sources (systemtray_linux.go,
single_instance*.go, autostart_manager.go, autostart_linux.go) + wails.io docs
(systray, lifecycle, manager API), Wails releases (v3.0.0/3.1.0 GA dates, v2.17.1),
pywebview API docs + changelog + instance.py + official pystray example, pystray
usage/FAQ/setup.py, Apple SMAppService/LSUIElement docs, freedesktop XDG autostart
spec, user@.service(5) man page, Microsoft Run/RunOnce key docs.
Local: `local_llm_monitor/collector.py`, `server.py`, `store.py`, `config.py`,
`docs/future-work.md`.
