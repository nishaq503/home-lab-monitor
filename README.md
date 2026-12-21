# home-lab-monitor

[![CI](https://github.com/nishaq503/home-lab-monitor/actions/workflows/ci.yml/badge.svg)](https://github.com/nishaq503/home-lab-monitor/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.15-4B8BBE?logo=python&logoColor=white)
[![uv](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/uv/main/assets/badge/v0.json)](https://docs.astral.sh/uv/)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://docs.astral.sh/ruff/)
[![ty](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ty/main/assets/badge/v0.json)](https://docs.astral.sh/ty/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)

Performance dashboard for the local **Basalt** server running
`Qwen4-35B-A3B-NVFP4` on this workstation. The serving runbook lives in
[docs/local-llm.md](docs/local-llm.md); future ideas in
[docs/future-work.md](docs/future-work.md).

One stdlib-only Python process (zero dependencies): it polls Basalt once a
second, persists every sample to SQLite, and serves a live dashboard on
**http://127.0.0.1:8090**. Domain vocabulary lives in [GLOSSARY.md](GLOSSARY.md).

## Run

Prerequisites: [uv](https://docs.astral.sh/uv/) (fetches Python 3.15 on the
first run) and Basalt up on `http://127.0.0.1:8080`.

```sh
./run.sh                 # or: uv run python -m home_lab_monitor
```

Flags: `--basalt-url URL` (default `http://127.0.0.1:8080`), `--port N`
(default 8090), `--tick SECONDS` (default 1.0), `--db PATH` (default
`data/monitor.db`), `--host` (default `127.0.0.1` — keep it local; there is
no auth).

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

- **Ticks** — one row per successful poll (~45 columns): live prefill/decode
  tok/s, KV cells used vs the elastic ceiling, conversation size (slot 0),
  VRAM used/total/peak + experts/kv/other parts, RAM used/total +
  experts/page-cache/other parts, prefix-cache hit %, expert lookups per
  tier + hit %, GPU expert slots, GPU temp/power/util, draft acceptance,
  preemption and refusal counters, conversation-cache state, model state,
  uptime. Sources: `/metrics?format=prometheus`, `/v1/status`, `/slots`.
- **Turns** — one row per Basalt request, harvested from `/api/monitor`
  (Basalt's own ring keeps only the latest 100; the monitor backfills the
  ring on start, then follows it): prompt total, new (read) vs cached
  tokens, both phase speeds, TTFT, wall clock, draft acceptance, finish
  state. This is the flat per-turn timeline on the dashboard — Basalt
  records no conversation id, so turns are ordered, not grouped.

Basalt keeps no time-series storage of its own, so `data/monitor.db` _is_
the history. Ticks stop when Basalt is unreachable (no fake zeros); the
turn harvest is best-effort.

## Data & pruning

Retention is **unlimited by design**. The dashboard footer shows the DB
file size and row counts; the prune panel deletes everything older than a
date you pick — it estimates the rows and reclaimable space first and only
prunes after you confirm (`DELETE` + `VACUUM`, so the disk space actually
comes back). The estimate spreads the current file size evenly over all
rows: close enough to decide with, and labelled an estimate.

## Layout

```
home-lab-monitor/
├── pyproject.toml            # uv project, Python >= 3.15, zero runtime deps; ruff/ty in dev group
├── run.sh                    # uv run python -m home_lab_monitor
├── .pre-commit-config.yaml   # prek hooks: ruff, ty, Biome, Prettier, shellcheck, shfmt
├── biome.json                # Biome: JS format (160 col) + recommended lint rules
├── .prettierrc.json          # Prettier: HTML/CSS/MD/JSON/YAML format (160 col)
├── .github/workflows/ci.yml  # CI: runs the same hooks on push and PRs
├── GLOSSARY.md              # domain vocabulary: tick, turn, prune, elastic ceiling
├── data/monitor.db           # SQLite (gitignored), WAL mode
├── docs/
│   ├── local-llm.md          # the Basalt serving runbook (moved here 2026-12-20)
│   └── future-work.md
└── home_lab_monitor/
    ├── __main__.py           # entry point, signal handling
    ├── config.py             # CLI flags + defaults
    ├── collector.py          # Basalt polling thread (prometheus parse, status, slots, monitor ring)
    ├── store.py              # SQLite schema, ticks/turns, history bucketing, prune + estimate
    ├── server.py             # stdlib http.server: dashboard page + JSON API
    └── web/                  # index.html, app.js, style.css — vanilla JS, hand-rolled SVG charts
```

## Development

Hooks run through [prek](https://prek.j178.dev), a fast pre-commit-compatible
runner. One-time setup:

```sh
uv tool install prek   # the hook runner
prek install           # wire the git hook
```

Every `git commit` then runs them: formatters (`ruff format`, Biome, Prettier,
`shfmt`) auto-fix and re-stage; checkers (`ruff check`, `ty`, Biome lint,
shellcheck) fail the commit. Python tools are pinned in `uv.lock` — invoke
them with `uv run`. Line width is **160** repo-wide. CI runs the same hooks
(`prek run --all-files`) on every push and pull request; a manual full check
is the same command.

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
npx skills add trailofbits/skills@modern-python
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
- **modern-python** (`trailofbits/skills@modern-python`) — uv/ruff/ty
  conventions for this repo's Python toolchain.
- **gh-fix-ci** (`openai/skills@gh-fix-ci`) — debug and fix failing GitHub
  Actions checks with `gh`.
- **block-no-verify-hook** (`wshobson/agents@block-no-verify-hook`) —
  PreToolUse guard that stops agents bypassing the hooks with `--no-verify`;
  wired in `.claude/settings.json` (machine-local) and `.codex/hooks.json`
  (shared).

Install:

```sh
npx skills add j178/prek@prek
npx skills add trailofbits/skills@modern-python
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
minimal/standard/maximum presets. Worth having before the desktop app's Rust
core lands (issue #13).

Install (project-local):

```sh
npx skills add leonardomso/rust-skills@rust-skills
npx skills add vicnaum/rust-magic-linter@rust-magic-linter
```
