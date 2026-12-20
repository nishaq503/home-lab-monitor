# Rewrite-backend estimate: Rust/Go port of the monitor backend

Ticket [#4](https://github.com/nishaq503/local-llm-monitor/issues/4) · branch `research/rewrite-backend-estimate` · 2026-12-20

## Verdict

The backend is a small, fully-enumerable port surface: **837 lines of Python** (29.5 KB) across five modules, talking to exactly three external contracts (Basalt's HTTP surface, the SQLite file, the JSON HTTP API). A mechanical port is **~7–9 person-days in Go, ~9–12 in Rust** including a parity harness and build-matrix CI. Measured footprint of both candidates is an order of magnitude below the frozen-Python path (live Python monitor: ~49 MB RSS; Go rewrite probe: ~12 MB; Rust rewrite probe: ~7 MB). Both fit the lean budget (≲200 MB, ~0% idle CPU) with huge margin; the shell's system WebView dominates real app memory either way. **Go is the easier mechanical port and build matrix; Rust is the leaner idle process.** Final pick belongs to ticket #6.

Measured from `main` @ a153ef3 (sizes: `du -b local_llm_monitor/*.py`):

| Module            | Lines   | Bytes                 | Does                                                                                               | Depends on                                  |
| ----------------- | ------- | --------------------- | -------------------------------------------------------------------------------------------------- | ------------------------------------------- |
| `collector.py`    | 287     | 11,765                | 1 Hz poll loop; Prometheus text parse; 4 HTTP fetches; builds 52-column tick + 23-column turn rows | `urllib.request`, `json`, `re`, `threading` |
| `store.py`        | 328     | 10,124                | SQLite ticks/turns (WAL), bucketed history, prune + VACUUM, db info                                | `sqlite3`, `threading`, `os`, `pathlib`     |
| `server.py`       | 136     | 4,942                 | HTTP/1.1 server: 6 JSON endpoints + static `web/` serving with traversal guard                     | `http.server`, `json`, `urllib.parse`       |
| `config.py`       | 41      | 1,520                 | 5 CLI flags with defaults                                                                          | `argparse`, `dataclasses`                   |
| `__main__.py`     | 42      | 1,112                 | Wiring, SIGTERM handling, clean shutdown                                                           | `signal`, `threading`                       |
| `__init__.py`     | 3       | 84                    | version string                                                                                     | —                                           |
| **Total backend** | **837** | **29,547 (~29.5 KB)** |                                                                                                    | stdlib only                                 |

### 2.1 Basalt endpoints (outbound)

Base URL `--basalt-url` (default `http://127.0.0.1:8080`), 3 s timeout, per-tick:

| Endpoint                         | Used as                                                                                                                                                                                                                                                                                                                                                                                                                                                          | Failure policy                                    |
| -------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------- |
| `GET /metrics?format=prometheus` | Prometheus text exposition; **35 `basalt_*` families** consumed (30 unlabelled via `total()`, 5 label-sliced: `gpu_memory_part_bytes{part}`, `ram_part_bytes{part}`, `expert_lookups_total{tier}`, `kv_refused_total{reason}`, `queue_refused_total{reason}`)                                                                                                                                                                                                    | tick fails → Basalt marked down, last status kept |
| `GET /v1/status`                 | JSON dict; fields read: `loading`, `loaded`, `asleep`, `model`, `engine`, `uptime_s`, `concurrency.running`, `activity.{requests,in_flight}`, `context`                                                                                                                                                                                                                                                                                                          | same as metrics                                   |
| `GET /slots`                     | JSON array; first dict's `tok_s`, `ctx_used`, `reused`, `state` (state machine: `prefill`/`decoding`/`reading`/`generating`)                                                                                                                                                                                                                                                                                                                                     | best-effort, swallowed                            |
| `GET /api/monitor`               | JSON `{requests: [...]}` ring (Basalt keeps latest 100); per request: `id`, `started_at`, `finished_at`, `state`, `http_status`, `path`, `stream`, `error`, `wallclock_s`, `first_token_s`, `usage.{prompt_tokens, completion_tokens, prompt_tokens_details.cached_tokens, completion_tokens_details.reasoning_tokens}`, `timings.{prompt_n, cache_n, prompt_ms, prompt_per_second, predicted_n, predicted_ms, predicted_per_second, draft_n, draft_n_accepted}` | best-effort, swallowed                            |

Derived values to reproduce exactly: `cache_pct` = hit/query×100, `expert_hit_pct` = vram/Σtiers×100, `draft_acc_pct` = accepted/total×100 (rounded to 3 dp, `None` on zero/missing whole); `_derive_state` precedence loading > unloaded > asleep > slot-state > busy > idle. The Prometheus parser is two regexes over `name{labels} value` lines, `#`-comment skipping (`collector.py:23-48`).

### 2.2 SQLite schema (`data/monitor.db`)

The live DB must stay openable by the rewritten binary — DDL must be byte-identical:

- `ticks`: `ts REAL PRIMARY KEY` + **52 columns** (10 REAL, 1 TEXT `model_state`, 41 INTEGER), `INSERT OR REPLACE` per tick.
- `turns`: `id TEXT PRIMARY KEY` + 22 more columns, `INSERT OR REPLACE` (executemany) per harvest.
- `CREATE INDEX IF NOT EXISTS idx_turns_started ON turns (started_at)`.
- `PRAGMA journal_mode=WAL`, `PRAGMA synchronous=NORMAL`; write connection single (locked), read connections fresh per query (WAL concurrent readers).
- `_db_bytes` sums `monitor.db` + `-wal` + `-shm` sizes (reported in `/api/db` and prune estimate).
- Queries: latest tick; turns `ORDER BY started_at DESC LIMIT ?`; history = `CAST(ts/? AS INTEGER)*?` bucketing with `AVG` over **26 columns**, `max_points=600`, floats rounded to 3 dp; prune estimate = size × rows-older/total-rows; prune = DELETE + `VACUUM`.

### 2.3 JSON HTTP API (inbound)

Bind `--host`/`--port` (default `127.0.0.1:8090`), HTTP/1.1, no auth, localhost-only:

| Route                      | Params                               | Response                                                                                                                                  |
| -------------------------- | ------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------- |
| `GET /api/snapshot`        | —                                    | `{now, monitor, tick, db}` — monitor = up/last_ok_at/age_s/error/model/engine/loaded/loading/asleep/uptime_s/concurrency/activity/context |
| `GET /api/history`         | `window` (default 3600; ≤0 = all)    | `{window_s, bucket_s, points[]}`                                                                                                          |
| `GET /api/turns`           | `limit` (default 100, clamped 1–500) | `{turns: [...]}`                                                                                                                          |
| `GET /api/db`              | —                                    | `{file_bytes, ticks, turns, oldest_ts, newest_ts}`                                                                                        |
| `POST /api/prune/estimate` | body `{"before": ts}`                | rows + `est_bytes_reclaimed`                                                                                                              |
| `POST /api/prune`          | body `{"before": ts}`                | deleted counts + bytes before/after                                                                                                       |

Error contract: `{"error": "<ExcType>: <msg>"}` — 500 on GET failures, 400 on POST failures, 404 unknown `/api/*`. Static: serve `web/` with a per-suffix content-type map, `Cache-Control: no-store`, path resolved and checked `is_relative_to(WEB_DIR)` (traversal guard). CLI parity: `--basalt-url --host --port --tick --db` (tick floored at 0.2 s).

## 3. Candidate libraries

### Rust

| Need             | Pick                                                                                                                                                             | Notes                                                                                                                                                                                                                                          |
| ---------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| SQLite           | `rusqlite` with `bundled`                                                                                                                                        | Compiles SQLite amalgamation into the binary — no system libsqlite3, works on every target ([rusqlite README](https://github.com/rusqlite/rusqlite)). Needs a C toolchain for the target (native `cc`, or `cargo-zigbuild`/`xwin` when cross). |
| HTTP client      | `ureq` v3                                                                                                                                                        | Blocking, minimal — 1:1 with `urllib.request`; TLS unneeded (localhost) ([crates.io](https://crates.io/crates/ureq)).                                                                                                                          |
| Prometheus parse | hand-rolled `regex` (2 patterns, ~15 lines) or [`prometheus-scrape-parser-rs`](https://docs.rs/crate/prometheus-scrape-parser-rs/latest) (port of Go's `expfmt`) | The Python parser is trivial; a crate is optional.                                                                                                                                                                                             |
| JSON             | `serde_json`                                                                                                                                                     | Untyped `Value` maps 1:1 to the current dict-based code.                                                                                                                                                                                       |
| HTTP server      | `tiny_http` (sync) or `axum`                                                                                                                                     | 136-line surface; either is ample.                                                                                                                                                                                                             |
| Shell            | Tauri v2                                                                                                                                                         | Backend becomes the Tauri Rust core — drops in as a crate; shell choice is ticket #2/#6.                                                                                                                                                       |

### Go

| Need             | Pick                               | Notes                                                                                                                                                                                                                                                                                                                                                                |
| ---------------- | ---------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| SQLite           | `modernc.org/sqlite`               | CGo-free transpiled port, `database/sql` driver — cross-compiles with `CGO_ENABLED=0` ([pkg.go.dev](https://pkg.go.dev/modernc.org/sqlite)). `mattn/go-sqlite3` (cgo) would wreck the matrix.                                                                                                                                                                        |
| HTTP client      | `net/http` (stdlib)                |                                                                                                                                                                                                                                                                                                                                                                      |
| Prometheus parse | stdlib `regexp` + hand-rolled      | Same 2-regex approach as Python.                                                                                                                                                                                                                                                                                                                                     |
| JSON             | `encoding/json` + `map[string]any` | Mirrors the dict plumbing.                                                                                                                                                                                                                                                                                                                                           |
| HTTP server      | `net/http` (stdlib)                |                                                                                                                                                                                                                                                                                                                                                                      |
| Shell            | Wails v2                           | Go backend in-process; **cgo required** for the native WebView bindings ([v2 darwin frontend](https://github.com/wailsapp/wails/blob/master/v2/internal/frontend/desktop/darwin/frontend.go)), and `wails build` refuses cross-compilation — build on each target OS ([v2 cmd/wails/build.go](https://github.com/wailsapp/wails/blob/master/v2/cmd/wails/build.go)). |

## 4. Build matrix

Measured toolchains on this machine: go1.27.5, rustc 1.100.0. Rust tiers per [rustc platform support](https://doc.rust-lang.org/rustc/platform-support.html).

| Target          | Rust                                                                                                                                                                                                                                                                                                                             | Go (backend alone, pure)          | Go under Wails v2                                                                   |
| --------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------- | ----------------------------------------------------------------------------------- |
| linux-x64       | `x86_64-unknown-linux-gnu` (tier 1); musl variant for portability                                                                                                                                                                                                                                                                | `GOOS=linux GOARCH=amd64`, native | build on Linux                                                                      |
| linux-arm64     | `aarch64-unknown-linux-gnu` (tier 2) — cross C toolchain for bundled SQLite (`cargo-zigbuild`/`cross`)                                                                                                                                                                                                                           | pure cross, `CGO_ENABLED=0`       | build on arm64 Linux (or qemu)                                                      |
| macOS x64       | `x86_64-apple-darwin`; cross from Linux needs osxcross — realistically macOS runners                                                                                                                                                                                                                                             | pure cross                        | build on macOS                                                                      |
| macOS arm64     | `aarch64-apple-darwin`                                                                                                                                                                                                                                                                                                           | pure cross                        | build on macOS                                                                      |
| macOS universal | `lipo` the two slices                                                                                                                                                                                                                                                                                                            | same                              | same (`wails build -universal` style lipo)                                          |
| windows-x64     | `x86_64-pc-windows-msvc` (tier 1); bundled SQLite cross needs `xwin`, or Windows runner                                                                                                                                                                                                                                          | pure cross                        | build on Windows                                                                    |
| windows-arm64?  | `aarch64-pc-windows-msvc` exists (tier 2, host tools); **Tauri v2 support is unofficial-CI territory** ([tauri-action#952](https://github.com/tauri-apps/tauri-action/issues/952), [v2 docs "Building for 32-bit or ARM"](https://v2.tauri.app/distribute/windows-installer)) but recent reports ship it via Windows ARM runners | `GOOS=windows GOARCH=arm64`, pure | **officially supported** ([Wails FAQ](https://wails.io/faq): Windows AMD64 + ARM64) |

Matrix difficulty: Go-backend ≪ Rust ≪ Go-under-Wails (Wails forces per-OS build runners regardless of language choice — the shell, not the backend, sets CI shape; packaging detail is ticket #8).

## 5. Footprint — measured, not guessed

Method (2026-12-20, Arch x64): two probe programs mirroring the backend's steady state — open SQLite, WAL + NORMAL, create schema, insert 1000 tick rows, idle at 1 Hz. Go probe links `modernc.org/sqlite`; Rust probe links `rusqlite(bundled)` + `ureq` + `serde_json` + `regex` (the real candidate set). `VmRSS` from `/proc/<pid>/status` after 6 s idle; binaries stripped release builds.

|                        | Frozen Python (baseline, ticket #3)                                                                                                        | Go rewrite                                                            | Rust rewrite             |
| ---------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------- | ------------------------ |
| Disk (backend payload) | frozen CPython + stdlib: est. 30–60 MB _(#3 owns the number)_                                                                              | **6.5 MB** single binary                                              | **8.6 MB** single binary |
| Idle RSS               | **~49 MB measured** — live `python -m local_llm_monitor` on this machine (`VmRSS`/`VmHWM` 49,884 kB); frozen build lands in the same range | **11.7 MB** (Go runtime GC headroom; tunable via `GOGC`/`GOMEMLIMIT`) | **7.4 MB** (no GC heap)  |
| Idle CPU               | ~0 (1 Hz sleep)                                                                                                                            | ~0 (same)                                                             | ~0 (same)                |

Caveats: probes exclude the HTTP serving and shell layers, which add little per-language; the real app's memory is dominated by the system WebView (WebView2 / WKWebView / WebKitGTK) identically for either choice. All three paths clear ≲200 MB and ≲30 MB installer easily; the rewrite's win is ~40 MB of resident RAM and a single self-contained binary versus a frozen-interpreter bundle.

## 6. Effort estimate (mechanical port, no behaviour change)

LOC projection: Go ≈ 1.3–1.6× Python (~1,100–1,400 lines); Rust ≈ 1.8–2.2× (~1,500–1,900 lines, typed error handling).

| Work item                                                                                                                    | Rust                                   | Go                                    |
| ---------------------------------------------------------------------------------------------------------------------------- | -------------------------------------- | ------------------------------------- |
| config/CLI (5 flags)                                                                                                         | 0.25 d                                 | 0.25 d                                |
| store (schema DDL verbatim, WAL, 6 query shapes, prune)                                                                      | 1.5 d                                  | 1 d                                   |
| collector (Prom parse, 4 fetches, 52-field tick, 23-field turn, state machine)                                               | 2 d                                    | 1.5 d                                 |
| server (6 endpoints + static + traversal guard + error contract)                                                             | 1 d                                    | 0.75 d                                |
| entrypoint/signals                                                                                                           | 0.25 d                                 | 0.25 d                                |
| Parity harness: stub Basalt fixture → diff tick JSON, history buckets, API responses, DB schema dump between Python and port | 1.5 d                                  | 1.5 d                                 |
| Build-matrix CI (5–7 targets per §4)                                                                                         | 2–3 d                                  | 1–1.5 d                               |
| **Subtotal**                                                                                                                 | **8.5–9.5 d**                          | **6.25–6.75 d**                       |
| Shell integration (Tauri/Wails wiring; tray handoff from #5)                                                                 | 1–2 d                                  | 1–2 d                                 |
| **Total**                                                                                                                    | **~9.5–11.5 person-days (≈2–2.5 wks)** | **~7.5–8.5 person-days (≈1.5–2 wks)** |

Risks / notes:

- **Contract drift**: Basalt is v0.10 and moving; the parity harness (§6) is what makes the port safe, not the LOC count.
- **Wails cgo**: Go-under-Wails loses pure cross-compilation; the backend alone stays pure-Go, so a future shell switch doesn't strand the port.
- **Rust bundled SQLite cross-compilation** needs zig/xwin toolchains in CI — routine but fiddly.
- **Python 3.15 floor** (`requires-python >= 3.15`) is itself a freezing risk (ticket #3); the rewrite sidesteps interpreter availability entirely.
- Multi-device north star (#7): neither language changes the seam math — collector/store/server split ports 1:1 into a per-Node library either way.

## Recommendation

If ticket #6 lands on a Go shell (Wails), the Go port is the cheapest path end-to-end. If it lands on Tauri, the Rust port is the natural companion and the leanest resident process. The port itself is small enough that either choice is reversible at ~2 person-weeks; the contracts in §2 are the real asset to protect, and the parity harness is the cheapest insurance.
