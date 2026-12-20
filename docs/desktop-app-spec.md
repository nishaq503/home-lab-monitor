# home-lab-monitor desktop app — v1 spec

Implementation-ready. Assembled 2026-12-20 by the wayfinder map
([issue #1](https://github.com/nishaq503/home-lab-monitor/issues/1)) from tickets #2–#12.
Decisions live in ADRs [`docs/adr/0001`](adr/0001-tauri-v2-rust-core.md)–[0003](adr/0003-config-surface.md);
evidence in [`docs/research/`](research/); per-ticket resolutions in the issue comments.

## 1. What this is

A resident tray app for Linux/macOS/Windows that monitors a Basalt **Node**
([GLOSSARY.md](../GLOSSARY.md)): polls it once a second, persists ticks/turns to SQLite, and
serves the dependency-free dashboard on localhost. The first component of a home-lab
monitoring suite; the multi-device **Hub** is the north star, reserved through data/API
seams (§7). Building the app is a follow-on effort; this document is its input.

- **Name / identifier**: ships as **home-lab-monitor** from v1; identifier
  `com.najibishaq.home-lab-monitor` (macOS bundle ID, Windows install identity, seeds the
  Linux single-instance D-Bus name). It locks at first install — changing it later orphans
  autostart registrations, login items, and single-instance locks.
- **Distribution**: unsigned, GitHub Releases only (§5).
- **Posture**: localhost-only by default — warned, not locked (§6).

## 2. Architecture and stack

ADR [`0001`](adr/0001-tauri-v2-rust-core.md); evidence:
[shell survey](research/shell-framework-survey.md), [rewrite estimate](research/rewrite-backend-estimate.md).

**Tauri v2 shell + Rust core**, system WebView per platform (WebKitGTK 4.1 / WKWebView /
WebView2); no browser engine shipped. The monitor backend is ported to Rust as the app
core; the stdlib Python backend retires behind a parity gate (§2.4).

### 2.1 Core: port surface

837 LOC across five modules (`collector`, `store`, `server`, `config`, entry) — full
enumeration incl. derived values in
[rewrite estimate §2](research/rewrite-backend-estimate.md). Candidate libraries:
`rusqlite` (bundled), `ureq`, `serde_json`, `regex`, `tiny_http` or `axum`.

Three byte-compatibility contracts:

1. **Basalt outbound** — four endpoints per tick: `GET /metrics?format=prometheus`
   (35 `basalt_*` families), `GET /v1/status`, `GET /slots`, `GET /api/monitor` (ring,
   latest 100). Derived values (`cache_pct`, `expert_hit_pct`, `draft_acc_pct`,
   `_derive_state` precedence) reproduced exactly. Failure policy: metrics/status fail →
   Node marked down, last status kept; slots/monitor best-effort, swallowed.
2. **SQLite DDL** — the live `monitor.db` stays openable: `ticks` (`ts REAL PRIMARY KEY`
   - 52 columns), `turns` (`id TEXT PRIMARY KEY` + 22), `idx_turns_started`, WAL +
     `synchronous=NORMAL`, single write connection, `_db_bytes` summing db/-wal/-shm. v1
     adds the §7 seam reservations (node column, composite PKs) through a one-time rebuild
     migration — the contract is preserved _through_ migration.
3. **JSON API inbound** — six routes, frozen: `GET /api/snapshot`, `GET /api/history`,
   `GET /api/turns`, `GET /api/db`, `POST /api/prune/estimate`, `POST /api/prune`. Error
   contract `{"error": "<ExcType>: <msg>"}` (500 GET / 400 POST / 404 unknown `/api/*`);
   static `web/` serving with traversal guard and `Cache-Control: no-store`. Additive-only
   changes thereafter (§7).

### 2.2 Serving and residency

- **In-process HTTP server** (port of `server.py`) on configured `host:port` (default
  `127.0.0.1:8090`) serves the embedded dashboard + API. The vanilla-JS frontend is
  **frozen**: zero changes to it, ever.
- **Tray**: `tray-icon` feature. Linux: a menu must be set (icon invisible without one)
  and `linux-ksni` enables click events; macOS: icon built on the main thread with the
  event loop running. Menu = Show dashboard · Settings… · Start at login · Quit (quit →
  `app.exit(0)`).
- **Close ≠ quit**: `CloseRequested` → `prevent_close()` + `hide()`; the tray re-shows.
  Test trap: `xdotool windowclose` force-destroys the X window — close tests must send a
  real `WM_DELETE_WINDOW` protocol message.
- **Single instance**: `tauri-plugin-single-instance`, registered **first**; the second
  launch hands off (show + focus the existing window, label `main`).
- **Instance lock vs the headless CLI**: startup port probe on the configured port —
  owner mode binds and serves; attach mode (port taken) skips server + poller and points
  the window at `http://127.0.0.1:<port>`. Verified in the Linux spike (#12).
- **Autostart**: plugin defaults per §4.4.

### 2.3 Spike reference (Linux, #12)

tauri 2.13.1 (`tray-icon` 0.27.0 + `linux-ksni`, ksni 0.3.9), single-instance 2.5.5,
wry 0.58.2 / muda 0.22.3 / tao 0.38.0, system WebKitGTK 2.54.4 (libsoup 3.8.1); Arch x64,
GNOME Wayland. Owner/attach probe, single-instance handoff, and close≠quit verified.
Tray visibility was unverifiable on that GNOME (no SNI host without the
AppIndicator/KStatusNotifier extension) — the user path is to install and enable it.

### 2.4 Parity gate and Python retirement

A stub-Basalt fixture harness diffs tick rows, history buckets, API responses, and the
schema dump between Python and Rust (whitelisting §7's reserved additions). Green before
cutover; then Python leaves the runtime path and the repo migrates to Rust tooling
(cargo/clippy/rustfmt hooks join prek; uv/ruff/ty retire with it).

## 3. Footprint budget and verification

Budget (settled at charting): **≲200 MB RAM idle · ~0% idle CPU · installer ≲30 MB**.

| Platform    | Idle (measured)                                                                               | vs budget                                    |
| ----------- | --------------------------------------------------------------------------------------------- | -------------------------------------------- |
| Windows x64 | 141.6 MB private (Dawloom, Tauri 2.12.7)                                                      | inside                                       |
| macOS arm64 | 59.5 MiB all processes (Woliński)                                                             | inside                                       |
| Linux x64   | **tree PSS ≈ 402 MiB** steady (spike #12: medians 401.8 up / 403.0 down; transient max 427.4) | **~2× over — recorded as the Linux ceiling** |

Per the #6 decision rule ≲200 MB stands for Windows/macOS; on Linux the WebKitGTK
web+network stack (≈258 MiB PSS) dominates and the measured number **is** the ceiling.
Basalt down ≈ up (worst-case polling ≈ 1 MiB): a down Basalt costs ~nothing per tick, and
down-at-startup is handled by the collector loop. Installer: the Windows installer
measured 1.07 MB; deb/rpm/dmg/NSIS sizes are verified per release against ≲30 MB.

**Verification method** (per release + nightly):

- Metric: tree PSS = `/proc/<pid>/smaps_rollup` Pss summed over the whole process tree
  (main + WebKitWebProcess + WebKitNetworkProcess); main-process private RSS secondary.
- Protocol: packaged release artifact · owner mode on a non-default port · 60 s idle ·
  **median of ≥3 samples** (±25 MiB GC/JIT transients observed) · Basalt up and down
  (dead-port simulation acceptable) · per platform.
- Cadence: a manual checklist every release across all three platforms + a nightly Linux
  CI job recording the RSS trend. **Never a hard gate** (runner noise).
- Secondary checks: show-on-click latency (macOS WebKit may refuse to paint a hidden
  window — 4/50 launches stalled 7.9–80.2 s — so never gate readiness on
  `requestAnimationFrame`), time-to-first-dashboard, idle CPU ≈0 (a 1 Hz sleep; a budget
  to verify per platform, not a published guarantee).

## 4. Packaging per platform

Ticket #8 resolution.

### 4.1 Artifacts

| Platform    | Artifacts                                 | Build base / notes                                                                                                                       |
| ----------- | ----------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| Linux x64   | `.deb`, `.rpm`, bare-executable `.tar.gz` | `ubuntu-22.04` — lowest practical glibc floor; Ubuntu 22.04 / Debian 12 documented `libwebkit2gtk-4.1` baseline                          |
| Linux arm64 | `.deb`, `.rpm`                            | `ubuntu-24.04-arm` (GA Aug 2025); slightly newer floor, acceptable for ARM hosts                                                         |
| Arch Linux  | PKGBUILD in the repo (`makepkg -si`)      | no CI artifact; AUR remains planned future work                                                                                          |
| Windows x64 | NSIS installer                            | per-user install, no admin; Tauri's default bundler. No MSI, no portable zip; arm64 deferred (unofficial-CI territory, tauri-action#952) |
| macOS arm64 | `.dmg`                                    | `macos-latest`; Basalt never runs on macOS → remote-Basalt niche; universal/Intel deferred                                               |

Rejected / deferred: **AppImage** (tauri#9812: webkit2gtk is not bundleable, and it still
grows past 70 MB — over the installer budget — while the host must provide webkit2gtk-4.1
anyway) · Flatpak · Windows arm64 · macOS Intel/universal. deb/rpm declare the
`libwebkit2gtk-4.1` + appindicator dependencies for apt/dnf.

### 4.2 Release workflow

Push a **`v*` tag** (must match the `Cargo.toml` version; single-sourced) → GitHub
Actions via `tauri-action`, one build per OS runner; default artifact names derived from
the product name. Every release attaches one **`SHA256SUMS.txt`** covering all artifacts.
No pre-release channel in v1 — a `-rc` tag suffix marks a pre-release if ever needed. The
existing `prek` CI job is unchanged.

### 4.3 Data and config layout

Default `db_path` resolves to the per-platform data dir: Linux
`~/.local/share/home-lab-monitor/monitor.db` · Windows `%LOCALAPPDATA%\home-lab-monitor\`
· macOS `~/Library/Application Support/home-lab-monitor/`. `config.toml` lives in the
per-platform config dir (§6); ADR-0003's `local-llm-monitor` dir names predate the
rename — the shipped name wins.

**Legacy repo DBs**: no auto-discovery — a packaged app cannot reliably find a repo
checkout. Users point `db_path` at the old `data/monitor.db` (Settings file picker +
release-notes documentation); the app opens it in place and the §7 rebuild migration runs
against it there. Fresh installs start empty.

### 4.4 Start-at-login

Tauri autostart plugin defaults: **XDG `.desktop`** (Linux — full session environment,
tray host already up) · **LaunchAgent plist** (macOS — the plugin does not expose
SMAppService; LaunchAgent works on all versions) · **HKCU Run key, CurrentUser mode**
(Windows — per-user, no admin; the StartupApproved blob is written so Task Manager shows
the entry enabled). Registration takes effect at next login. The tray checkbox mirrors
`is_enabled`; the wizard default is **off**. **No systemd-unit mode in v1** — headless
users keep the CLI and can write their own unit (the `docs/future-work.md` recipe).

### 4.5 Unsigned-UX documentation

A README "Installing" section (rewritten for the rename) plus a release-notes template
repeating the per-OS first-launch steps on every release, because that is where users
land:

- **Windows**: SmartScreen hard block until reputation builds — _More info → Run
  anyway_; some enterprises block outright.
- **macOS 15+**: the Control-click override is gone — _System Settings → Privacy &
  Security → Open Anyway_, plus the un-notarized "could not verify" dialog.
- **Linux**: no OS gate; apt/dnf resolve the webkit2gtk-4.1 + appindicator dependencies.

## 5. Distribution

Unsigned, GitHub Releases only. No auto-update in v1 — updates happen through the
Releases page. `SHA256SUMS.txt` per release (§4.2). Paid signing and store presence are
out of scope (§10).

## 6. Config surface

ADR [`0003`](adr/0003-config-surface.md).

- **File & precedence**: `config.toml` in the per-platform config dir is the source of
  truth; CLI flags > file > defaults. One loader shared by the desktop app and the
  headless CLI; every key mirrors a CLI flag. Invalid/missing values fall back to defaults
  with a logged warning; `tick_s` clamps ≥ 0.2.
- **Schema**: `basalt_url`, `node_name`, `tick_s`, `db_path`, `port`, `host`,
  `cors_origin`, `http_timeout_s`, `engine`. **No `autostart` key** — the OS plugin's
  state is the truth.
- **Knob tiers**: settings-UI general = Basalt URL, Node name, start-at-login ·
  file-advanced only = `tick_s`, `db_path`, `port`, `host`, `cors_origin`,
  `http_timeout_s`, `engine`.
- **Settings UI**: tray menu (Show dashboard · Settings… · Start at login · Quit);
  Settings… opens a small Tauri window; saves merge into the file, preserving hand-edited
  advanced keys; restart-required fields are labelled.
- **First-run wizard** (only when no config file exists; skippable → defaults written):
  ① Basalt URL + "Test connection" probing `{basalt_url}/health`, ② Node name (default
  hostname), ③ start-at-login (default off). Finish writes the config, enables autostart
  if chosen, starts collecting, opens the dashboard.
- **Node name**: editable in Settings until the DB stamp exists (§7), then disabled;
  rename stays a future operation.
- **Host guardrail**: a non-loopback `host` from the file is honored but persistently
  warned (tray tooltip + settings banner) — the dashboard has no auth. Localhost-only is
  the default posture, not a hard lock. The port-probe instance lock uses the configured
  `port`.
- **Apply semantics**: restart for everything except autostart (immediate).
- The Rust core owns config load + validation (serde TOML); the JS side never parses
  config.

## 7. Reserved multi-device seams

ADR [`0002`](adr/0002-multi-node-seam-reservations.md). The Hub is a **central store via
merge**: it pulls each Node's frozen `/api/*` surface and consolidates into its own store;
Node push is not assumed. v1 reserves:

1. **Node identity, stamped once** — `--node-name` (default: hostname) written into the
   DB exactly once (fresh creation or migration); identity is thereafter read **from the
   DB**; the flag only seeds DBs that lack one. Additive `node_name` field on
   `/api/snapshot`.
2. **Multi-Node-safe schema** — `node TEXT NOT NULL` on `ticks`/`turns`; composite PKs
   `(node, ts)` / `(node, id)`; upserts `ON CONFLICT(node, …)`; existing Python-era DBs
   undergo a one-time data-preserving rebuild migration on first Rust-core start
   (migration state owned by the core, e.g. `PRAGMA user_version`).
3. **Engine seam** — collector trait + runtime registry; `--engine` selects an
   implementation; **BasaltCollector** is the only registered impl in v1; all
   Basalt-specific knowledge stays in the collector module.
4. **API frozen-and-additive** — the six routes and payload shapes are frozen; Hub-era
   capabilities arrive as new routes or additive fields only; no version prefix in v1;
   **CORS opt-in** `--cors-origin` (inert by default) reserved for Hub-WebView
   cross-origin fetches.

Parity harness: declared divergences whitelisted (node column, composite PKs,
`node_name` field, meta table); everything else byte-exact. Hub-era, not v1: token auth,
TLS, Node discovery, Node-name uniqueness enforcement, LAN exposure.

## 8. Icon and branding

Assets committed under `packaging/icons/` (ticket #10):

- `icon.svg` — master, 512 viewBox: rounded rect `#0f1115` (dashboard `--bg`) with a
  `#262b36` (`--border`) rim; the dashboard pulse line `#5cc8ff` (`--accent`), stroke 56,
  round cap/join; geometry = the 16×16 favicon path (`local_llm_monitor/web/index.html`)
  scaled 28×.
- `icon.ico` — PNG-compressed entries 16/24/32/48/64/128/256 (Windows Vista+).
- `icon.icns` — PNG chunks ic07–ic14 (32→1024 px, macOS 10.7+ types; there is no 16 px
  PNG type — macOS synthesizes it from 32).
- `16x16.png` … `1024x1024.png` — Linux sizes; the tray consumes the PNG set.

Bundler wiring (tauri.conf icon list, desktop entries) is follow-on implementation
detail; the asset set is final.

## 9. CLI coexistence

- **One binary** with a `--headless` flag: skips window/tray, serves the dashboard
  exactly as today. The bare Linux executables ride along for servers.
- The configured-port probe remains the instance lock against a concurrently running CLI
  (§2.2).
- The Python CLI retires behind the parity gate (§2.4); the headless use case keeps
  working from the Rust binary.
- systemd user-service autostart remains the user's own recipe for headless machines
  (`docs/future-work.md`); the app ships no systemd mode (§4.4).

## 10. Out of scope

- **Building and publishing the app** — this spec is the deliverable; execution is a
  follow-on effort.
- **The Hub / laptop multi-device app, LAN exposure + token auth** — north star, future
  effort; only seams are reserved (§7).
- **Paid code signing, store presence, auto-update** — v1 is unsigned; updates via the
  Releases page.
- **Homebrew tap and Linux distro packages (AUR etc.)** — planned future work.
- **Non-Basalt engine adapters** (vLLM, llama.cpp, Ollama) — the seam is reserved (§7);
  adapters are future node-side work.

## 11. Sources

- ADRs: [0001 stack](adr/0001-tauri-v2-rust-core.md) ·
  [0002 seams](adr/0002-multi-node-seam-reservations.md) ·
  [0003 config](adr/0003-config-surface.md)
- Research: [shell survey](research/shell-framework-survey.md) ·
  [rewrite estimate](research/rewrite-backend-estimate.md) ·
  [frozen Python](research/freeze-python-backend.md) ·
  [tray mechanics](research/resident-tray-mechanics.md)
- Wayfinder map: [issue #1](https://github.com/nishaq503/home-lab-monitor/issues/1)
  (tickets #2–#12; resolutions in issue comments)
- Domain vocabulary: [GLOSSARY.md](../GLOSSARY.md)
