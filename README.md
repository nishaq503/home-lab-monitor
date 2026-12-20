# local-llm-monitor

Performance dashboard for the local **Basalt** server running
`Qwen4-35B-A3B-NVFP4` on this workstation. The serving runbook lives in
[docs/local-llm.md](docs/local-llm.md); future ideas in
[docs/future-work.md](docs/future-work.md).

One stdlib-only Python process (zero dependencies): it polls Basalt once a
second, persists every sample to SQLite, and serves a live dashboard on
**http://127.0.0.1:8090**.

## Run

Prerequisites: [uv](https://docs.astral.sh/uv/) (fetches Python 3.15 on the
first run) and Basalt up on `http://127.0.0.1:8080`.

```sh
./run.sh                 # or: uv run python -m local_llm_monitor
```

Flags: `--basalt-url URL` (default `http://127.0.0.1:8080`), `--port N`
(default 8090), `--tick SECONDS` (default 1.0), `--db PATH` (default
`data/monitor.db`), `--host` (default `127.0.0.1` — keep it local; there is
no auth).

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

Basalt keeps no time-series storage of its own, so `data/monitor.db` *is*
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
local-llm-monitor/
├── pyproject.toml            # uv project, Python >= 3.15, zero dependencies
├── run.sh                    # uv run python -m local_llm_monitor
├── data/monitor.db           # SQLite (gitignored), WAL mode
├── docs/
│   ├── local-llm.md          # the Basalt serving runbook (moved here 2026-12-20)
│   └── future-work.md
└── local_llm_monitor/
    ├── __main__.py           # entry point, signal handling
    ├── config.py             # CLI flags + defaults
    ├── collector.py          # Basalt polling thread (prometheus parse, status, slots, monitor ring)
    ├── store.py              # SQLite schema, ticks/turns, history bucketing, prune + estimate
    ├── server.py             # stdlib http.server: dashboard page + JSON API
    └── web/                  # index.html, app.js, style.css — vanilla JS, hand-rolled SVG charts
```

## Agent skills

Project-scoped skills for AI-assisted work on this repo, installed with the
[skills CLI](https://skills.sh), pinned in `skills-lock.json`, and living in
the gitignored `.agents/skills/`. Update everything with `npx skills update`.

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

## Vocabulary

- **tick** — one persisted gauge sample, once per second while Basalt answers.
- **turn** — one Basalt request (an `/api/monitor` record); in an agent
  conversation each API request is one turn.
- **prune** — manual deletion of rows older than a chosen date, with a
  pre-confirmed reclaim estimate, followed by VACUUM.
- **elastic ceiling** — Basalt's KV-pool capacity gauge
  (`basalt_kv_cache_capacity_tokens`), which moves as the expert cache and
  the KV pool trade VRAM.
