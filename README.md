# home-lab-monitor

[![CI](https://github.com/nishaq503/home-lab-monitor/actions/workflows/ci.yml/badge.svg)](https://github.com/nishaq503/home-lab-monitor/actions/workflows/ci.yml)
![Rust](https://img.shields.io/badge/rust-1.100%2B-f74c00?logo=rust&logoColor=white)
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)

Performance dashboard for the local **Basalt** server running
`Qwen4-35B-A3B-NVFP4` on this workstation. The serving runbook lives in
[docs/local-llm.md](docs/local-llm.md); future ideas in
[docs/future-work.md](docs/future-work.md).

One Rust binary: a resident Tauri tray app on the desktop, `--headless` on
servers. It polls Basalt once a second, persists every sample to SQLite, and
serves a live dashboard on **http://127.0.0.1:8090**. The Python-era CLI is
retired; the Rust parity harness (`src-tauri/tests/parity/`) keeps the port
honest against the committed baseline. Domain vocabulary lives in
[GLOSSARY.md](GLOSSARY.md).

## Run

### From a checkout (dev)

Prerequisites: the Rust toolchain (1.100+) and Basalt up on
`http://127.0.0.1:8080`.

```sh
cd src-tauri
cargo run                  # desktop tray app (debug build)
cargo run --release        # release binary
cargo run -- --headless    # headless: dashboard only, no window
```

The first launch walks a three-question wizard — Engines (a registry id
and URL per entry, with a connection test), Node name, start-at-login.
The tray menu then shows Node name and Basalt liveness, with Show, Settings…, the Start-at-login toggle,
and Quit.

### Installed package (Linux)

From the [Releases](https://github.com/nishaq503/home-lab-monitor/releases)
page: a `.deb` (apt) or `.rpm` (dnf) — both declare the WebKitGTK runtime
dependencies — or the bare `.tar.gz` (x86_64) binary. Arch: `makepkg -si`
from the repo root. Builds are unsigned: the first launch triggers an OS
security dialog; the expected steps are repeated in every release's notes.
Windows (NSIS) and macOS (arm64 dmg) artifacts ship from the same page.

## Configuration

`config.toml` in the per-platform config dir (`~/.config/home-lab-monitor/`
on Linux) is the source of truth; CLI flags override the file, the file
overrides defaults. A bad value degrades to the default with a logged
warning instead of bricking startup — `[[engines]]` entries are the
exception: an unknown engine id or duplicate entry refuses the config
with a clear error.

| key              | flag             | default                              |
| ---------------- | ---------------- | ------------------------------------ |
| `basalt_url`     | `--basalt-url`   | `http://127.0.0.1:8080`              |
| `node_name`      | `--node-name`    | machine hostname                     |
| `tick_s`         | `--tick`         | `1.0`                                |
| `db_path`        | `--db`           | per-platform data dir + `monitor.db` |
| `port`           | `--port`         | `8090`                               |
| `host`           | `--host`         | `127.0.0.1`                          |
| `cors_origin`    | `--cors-origin`  | unset (opt-in)                       |
| `http_timeout_s` | `--http-timeout` | `3.0`                                |
| `engine`         | `--engine`       | `basalt`                             |

Engines (spec #57) are declared as an `[[engines]]` array of tables —
registry-validated `id`s, per-entry `url`s, no duplicates:

```toml
[[engines]]
id = "basalt"
url = "http://127.0.0.1:8080"

[[engines]]
id = "ollama"
url = "http://127.0.0.1:11434"
```

Known ids: `basalt`, `ollama`, `llama.cpp`, `llama.cpp-router`, `vllm`,
`sglang`. Collectors for the non-Basalt engines land in #85–88; until
then only `basalt` collects. The `basalt_url` and `engine` keys above
are legacy: they still load, translated to a single `[[engines]]` entry
with a warning, and `--basalt-url`/`--engine` stay shorthand for a sole
entry.

Keep `host` on loopback: a loopback dashboard needs no auth. A non-loopback
host (tailnet IP or LAN opt-in) is honored but demands HTTP Basic — the
credential is generated into the 0600 secrets store on first exposed bind —
and raises a persistent warning (tray tooltip + settings banner).
There is deliberately no `autostart` key — the OS autostart plugin's state
(the tray toggle) is truth. The Settings window edits the `[[engines]]`
list and `node_name`, merge-saving them into the file and preserving
hand-edited advanced keys; saving the engine list retires the legacy
`basalt_url`/`engine` keys, and a legacy config's translation warning
shows in the window.

## Desktop app as a systemd user service

The desktop app (Rust/Tauri, `src-tauri/`) can run as a systemd **user**
service: it survives terminal and agent sessions and restarts on crash.
`ExecStart` below is the repo's release build (`cargo build --release`
inside `src-tauri/`); for an installed package use
`/usr/bin/home-lab-monitor`.

Write `~/.config/systemd/user/home-lab-monitor.service`:

```ini
[Unit]
Description=Home lab monitor (Basalt tray dashboard)

[Service]
Type=simple
WorkingDirectory=/home/<you>/Projects/home-lab-monitor
ExecStart=/home/<you>/Projects/home-lab-monitor/src-tauri/target/release/home-lab-monitor
# Desktop-session env a user service does not inherit:
Environment=WAYLAND_DISPLAY=wayland-0
Environment=XDG_SESSION_TYPE=wayland
Environment=DBUS_SESSION_BUS_ADDRESS=unix:path=/run/user/1000/bus
Restart=on-failure
RestartSec=5

[Install]
WantedBy=default.target
```

Then:

```sh
systemctl --user daemon-reload
systemctl --user start home-lab-monitor   # also: stop | restart | status
journalctl --user -u home-lab-monitor -f  # logs
```

Notes:

- **Not enabled at login.** The app's tray "start at login" toggle (XDG
  autostart) is the login path; enabling both double-launches — the second
  instance attaches to the first (single-instance by dashboard port). Use
  `systemctl --user enable home-lab-monitor` only if you skip the toggle.
- `WAYLAND_DISPLAY=wayland-0` is hardcoded; update it if your session's
  socket name changes after a re-login.
- The service holds the dashboard port (default 8090); stop it before
  starting another monitor on the same port.

## What it records

- **Ticks** — one row per successful poll (52 metric columns, plus timestamp and Node name): live prefill/decode
  tok/s, KV cells used vs the elastic ceiling, conversation size (slot 0),
  VRAM used/total/peak + experts/kv/other parts, RAM used/total +
  experts/page-cache/other parts, prefix-cache hit %, expert lookups per
  tier + hit %, GPU expert slots, GPU temp/power/util, draft acceptance,
  preemption and refusal counters, conversation-cache state, model state,
  uptime. Sources: `/metrics?format=prometheus`, `/v1/status`, `/slots`.
- **Turns** — one row per Basalt request, harvested from `/api/monitor`
  (Basalt's own ring keeps only the latest 100; every tick the monitor
  upserts all turns the ring exposes, so stored history outlives the
  ring): prompt total, new (read) vs cached tokens, both phase speeds,
  TTFT, wall clock, draft acceptance, finish state. This is the flat
  per-turn timeline on the dashboard — Basalt records no conversation id,
  so turns are ordered, not grouped.

Basalt keeps no time-series storage of its own, so the monitor's `monitor.db`
_is_ the history. Ticks stop when Basalt is unreachable (no fake zeros); the
turn harvest is best-effort.

## Data & pruning

The DB lives in the per-platform data dir —
`~/.local/share/home-lab-monitor/monitor.db` on Linux; `db_path` / `--db`
overrides it. A Python-era `monitor.db` opened in place (the old
`data/monitor.db` from a checkout) is rebuilt once on first open — tables
renamed aside, every row copied under the Node name, atomically — so history
survives the move off the CLI.

Retention is **unlimited by design**. The dashboard footer shows the DB
file size and row counts; the prune panel deletes everything older than a
date you pick — it estimates the rows and reclaimable space first and only
prunes after you confirm (`DELETE` + `VACUUM`, so the disk space actually
comes back). The estimate spreads the current file size evenly over all
rows: close enough to decide with, and labelled an estimate.

## Layout

```
home-lab-monitor/
├── .pre-commit-config.yaml   # prek hooks: cargo fmt/clippy/test, Biome, Prettier, shellcheck, shfmt
├── biome.json                # Biome: JS format (160 col) + recommended lint rules
├── .prettierrc.json          # Prettier: HTML/CSS/MD/JSON/YAML format (160 col)
├── .github/workflows/        # CI (hooks + harness tests), release, footprint trend
├── GLOSSARY.md               # domain vocabulary: tick, turn, prune, elastic ceiling
├── PKGBUILD                  # Arch package (makepkg -si)
├── docs/                     # ADRs, runbooks, future-work
├── frontend/                 # Tauri shell UI: wizard, settings (vanilla JS)
├── packaging/                # icons, release-notes template
└── src-tauri/                # Rust core: collector, store, server, config + Tauri shell
    ├── tests/                # parity harness (fixtures, baseline) + footprint tests
    └── web/                  # frozen dashboard: index.html, app.js, style.css
```

## Development

Hooks run through [prek](https://prek.j178.dev), a fast pre-commit-compatible
runner. One-time setup:

```sh
cargo install --locked prek   # the hook runner (or: brew install prek)
prek install                  # wire the git hook
```

Every `git commit` then runs them: formatters (`cargo fmt`, Biome, Prettier,
`shfmt`) auto-fix and re-stage; checkers (`cargo clippy`, Biome lint,
shellcheck) fail the commit; `cargo test` (unit + parity harness) gates Rust
changes. Biome/Prettier line width is **160** repo-wide; Rust follows rustfmt
defaults. CI runs the same hooks (`prek run --all-files`) on every push and
pull request; a manual full check is the same command.

## Agent skills

Project-scoped skills for AI-assisted work on this repo, installed with the
[skills CLI](https://skills.sh), pinned in `skills-lock.json`, and living in
the gitignored `.agents/skills/`. Update everything with `npx skills update`.

### TLDR

```sh
# install the packs
npx skills add pbakaus/impeccable@impeccable
npx skills add mattpocock/skills -s '*' -y \
  --exclude claude-handoff --exclude ea --exclude loop-me --exclude perfect-docs \
  --exclude setup-ts-deep-modules --exclude software-factory --exclude writing-beats \
  --exclude writing-fragments --exclude writing-shape --exclude git-guardrails-claude-code \
  --exclude migrate-to-shoehorn --exclude scaffold-exercises
npx skills add j178/prek@prek
npx skills add openai/skills@gh-fix-ci
npx skills add wshobson/agents@block-no-verify-hook
npx skills add DietrichGebert/ponytail -s '*' -y
npx skills add JuliusBrussee/caveman -s '*' -y
npx skills add leonardomso/rust-skills@rust-skills
npx skills add vicnaum/rust-magic-linter@rust-magic-linter

# one-time setup
.agents/skills/impeccable/scripts/impeccable hooks on
```

### `impeccable` — frontend design craft

From `pbakaus/impeccable@impeccable` (v4.13.16): audit, critique, polish,
simplify, animate, or redesign the dashboard UI — layout, typography, color,
motion, accessibility, edge cases.

Install (project-local):

```sh
npx skills add pbakaus/impeccable@impeccable
```

The skill ships a design hook that scans UI edits as they land. Enable it
per project after installing the skill:

```sh
.agents/skills/impeccable/scripts/impeccable hooks on
```

It writes the shared `.impeccable/config.json` plus harness manifests; local
consent stays in the gitignored `.impeccable/config.local.json`. Check wiring
with `impeccable hooks status`, disable with `impeccable hooks off`.

### Matt Pocock engineering skills — pack

From `mattpocock/skills` — 27 stable skills in the engineering and productivity
groups:

- **engineering:** ask-matt, code-review, codebase-design, diagnosing-bugs,
  domain-modeling, grill-with-docs, implement, implement-spec,
  improve-codebase-architecture, pr, prototype, research, retro,
  setup-matt-pocock-skills, tdd, to-spec, to-tickets, triage, wayfinder, wizard
- **productivity:** grill-me, grilling, handoff, teach, to-questionnaire,
  wait-what, writing-for-agents

Install the stable set (the picker also offers WIP `in-progress/` and
course-specific `misc/` skills; excluded here):

```sh
npx skills add mattpocock/skills -s '*' -y \
  --exclude claude-handoff --exclude ea --exclude loop-me --exclude perfect-docs \
  --exclude setup-ts-deep-modules --exclude software-factory --exclude writing-beats \
  --exclude writing-fragments --exclude writing-shape --exclude git-guardrails-claude-code \
  --exclude migrate-to-shoehorn --exclude scaffold-exercises
```

Per-repo configuration lives in `AGENTS.md` and `docs/agents/` (issue tracker,
triage labels, domain-doc rules); regenerate it with `setup-matt-pocock-skills`
if you switch trackers.

### Ponytail — least-code discipline

From `DietrichGebert/ponytail`: a "lazy senior dev" ruleset — solve the whole
task with the least new code. Seven skills:

- **ponytail** — the core discipline: the smallest change that fully solves
  the task; levels `lite` / `full` (default) / `ultra`.
- **ponytail-review** — review a change: logic, safety, load behavior, tests,
  speed, and whether every line is needed; reads the connected code, not just
  the diff.
- **ponytail-audit** — one-shot repo-wide audit: bugs, security holes, slow
  paths, risky untested code, what to delete/merge/split; ranked findings.
- **ponytail-debt** — debt ledger of every `shortcut:` comment the ruleset
  deferred; one-shot.
- **ponytail-gain** — measured savings (code, cost, speed) from the pack's
  benchmark; one-shot.
- **ponytail-help** — quick reference for levels, skills, and commands.
- **ponytail-task-to-pr** — task → branch → code → tests → PR, then up to 10
  review rounds; pushes to GitHub, so invoke it by name only.

Install (project-local):

```sh
npx skills add DietrichGebert/ponytail -s '*' -y
```

Skills-only, like the other packs: the pack's always-on `AGENTS.md` ruleset is
not copied — this repo's own `AGENTS.md` keeps that file. Per-turn injection
and level switching need a user-level harness plugin instead (see the pack's
INSTALL.md, e.g. `omp plugin install ponytail@ponytail`); none of that lives
in this repo.

### Caveman — token-terse communication pack

From `JuliusBrussee/caveman` (v5.1.0): "why use many token when few token do
trick" — shorter answers and smaller tool output, every original recoverable.
A style pack that pairs with Ponytail: Ponytail decides how much code gets
written, caveman decides how the reply reads. Twenty-two skills:

- **modes:** `caveman`, `ultracave` (maximum compression), `megacave`
  (Classical Chinese wenyan register) — output-style levels.
- **caveman-***: commit, compress, review, stats, help, explore, learn,
  discover, evidence-review, optimize, setup, manage — caveman-flavored
  workflows, from terse commits to token accounting to consent-gated fixes.
- **discipline:** `investigate-first`, `lean-build`, `safe-refactor`,
  `surgical-patch`, `verify-and-stop`, `migration` — evidence before edits,
  narrowest responsible layer, smallest sufficient proof set; plus
  `cavecrew` investigator/builder/reviewer presets.

Install (project-local):

```sh
npx skills add JuliusBrussee/caveman -s '*' -y
```

Like Ponytail, the always-on part is a user-level harness plugin, not repo
state: the installer links `~/.omp/caveman-plugin` into omp (`--only omp`;
add `--allow-git=root` on npm 12+), then restart omp — sessions get the
CAVEMAN badge and per-turn instructions. Per-project default mode lives in a
`.caveman.json` at the repo root (`defaultMode`: `caveman` / `ultracave` /
`megacave` / `off`); none is committed here. Review the skills before use —
they run with full agent permissions.

### DevOps & tooling skills

- **prek** (`j178/prek@prek`) — the hook runner's own guidance: config
  formats, languages, migrating from pre-commit.
- **gh-fix-ci** (`openai/skills@gh-fix-ci`) — debug and fix failing GitHub
  Actions checks with `gh`.
- **block-no-verify-hook** (`wshobson/agents@block-no-verify-hook`) —
  PreToolUse guard that stops agents bypassing the hooks with `--no-verify`;
  wired in `.claude/settings.json` (machine-local) and `.codex/hooks.json`
  (shared).

Install:

```sh
npx skills add j178/prek@prek
npx skills add openai/skills@gh-fix-ci
npx skills add wshobson/agents@block-no-verify-hook
```

### Rust skills

From `leonardomso/rust-skills@rust-skills` and
`vicnaum/rust-magic-linter@rust-magic-linter`: Rust rules for writing,
reviewing, and refactoring `.rs` code (borrow checker, lifetimes, Send/Sync,
public API design, async and unsafe guidance), plus strict Clippy lint
configurations that turn AI coding mistakes — `unwrap()`, silencing warnings
with `#[allow()]`, leftover debug code — into compiler errors, with
minimal/standard/maximum presets. Worth having for any `.rs` work in this
repo.

Install (project-local):

```sh
npx skills add leonardomso/rust-skills@rust-skills
npx skills add vicnaum/rust-magic-linter@rust-magic-linter
```
