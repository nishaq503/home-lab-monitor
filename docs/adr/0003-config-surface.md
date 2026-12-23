# Config surface: TOML file as source of truth, shell-owned settings UI, first-run wizard

The desktop app's settings — Basalt URL, tick, DB path, window/tray behaviour, start-at-login — must coexist with the headless CLI (ADR-0001), accommodate the multi-Node seams (ADR-0002), and cannot be a dashboard panel: the served frontend is frozen. Decided at map ticket #9 (grilling, 2026-12-20): **a TOML config file in the per-platform config dir is the source of truth — CLI flags override the file, the file overrides defaults — edited by a lean shell-owned settings UI and a first-run wizard.**

- **File & precedence**: `config.toml` in the per-platform config dir (`~/.config/home-lab-monitor/`, `%APPDATA%\home-lab-monitor\`, `~/Library/Application Support/home-lab-monitor/`). One loader shared by the desktop app and headless CLI; every key mirrors a CLI flag (`--http-timeout` joins for parity). Invalid values — empty strings, unknown engine ids, non-positive timeouts — fall back to defaults with a logged warning; a flag carrying an invalid value degrades to the default, not the file's. Keys absent from the file default silently (warning on every absent key would spam ordinary runs). A file that fails to parse or carries unknown keys is ignored whole with one warning. `tick_s` clamps ≥ 0.2 as in the Python era, with a warning when the clamp bites.
- **Schema**: `basalt_url`, `node_name`, `tick_s`, `db_path`, `port`, `host`, `cors_origin`, `http_timeout_s`, `engine`. **No `autostart` key** — the OS autostart plugin's state is the truth; the tray checkbox mirrors `is_enabled`.
- **Knob tiers**: settings-UI general = Basalt URL, Node name, start-at-login. File-advanced only = `tick_s`, `db_path`, `port`, `host`, `cors_origin`, `http_timeout_s`, `engine`.
- **Settings UI**: tray menu (Show dashboard · Settings… · Start at login · Quit); Settings… opens a small Tauri window. Saves merge into the file, preserving hand-edited advanced keys. Restart-required fields are labelled.
- **First-run wizard** (only when no config file exists; skippable → defaults written): ① Basalt URL + "Test connection" probing `{basalt_url}/health`, ② Node name (default hostname), ③ start-at-login (default off). Finish writes the config, enables autostart if chosen, starts collecting, opens the dashboard.
- **Node name**: editable in Settings until the DB stamp exists (ADR-0002), then disabled; rename stays a future operation.
- **Host guardrail**: a non-loopback `host` from the file is honored but persistently warned (tray tooltip + settings banner) — the dashboard has no auth (amended by #92: a non-loopback bind demands HTTP Basic from the 0600 secrets store; the honored-but-warned posture stands). "Localhost-only" is the default posture, not a hard lock. The port-probe instance lock uses the configured `port`.
- **Apply semantics**: restart for everything except autostart (immediate).
- **DB default**: the packaged app resolves `db_path`'s default to the per-platform data dir; layout and the migration story are owned by the packaging ticket (#8).

## Considered Options

- **Settings UI + internal store only (no user-facing file)** — rejected: the advanced tier (tick/db/port/host/cors/engine) wants a hand-editable file; TOML keeps comments; the headless CLI shares the same loader for free.
- **File only, no UI** — rejected: lay users (the distribution target) should never need to know a config file exists; the wizard + settings window carry the general knobs.
- **`autostart` config key** — rejected: it drifts from the OS mechanism (users toggle startup via OS settings); `is_enabled` is queryable per platform.
- **Settings panel inside the served dashboard** — rejected: breaks ADR-0001's frozen-frontend contract.
- **Silent defaults, no wizard** — weighed and rejected in favour of the wizard: URL, Node name, and autostart are exactly the questions a first-time user should answer once.

## Consequences

- The Rust core owns config load + validation; serde owns TOML parsing — the JS side never parses config.
- The spec (#11) carries a config-surface section; packaging (#8) integrates the data-dir default and migration; tray chrome surfaces Node name and Basalt liveness (per the #5 research).
- Autostart state lives only in the OS mechanism; Hub-era sync or config export/import must not assume a key.
- Host exposure is warned, not locked: a future hard localhost-only lock would be a spec change, not a code tweak.
