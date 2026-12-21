# Stub-Basalt parity harness

The repo's first test pattern (ticket #14, spec #13): a stub Basalt serves recorded
responses, the monitor runs as a black box against it, and the diff runner compares
only observable outputs. Every port slice gated on this; since the Python retirement
(#24) it is the regression suite (ADR-0001 byte-parity contract, ADR-0002 whitelist).

## Usage

```sh
python3 -m tests.parity capture --out DIR --monitor BIN [--monitor-arg=--headless]  # capture one bundle from a monitor run
python3 -m tests.parity diff BASE CANDIDATE   # compare bundles; exit 0 green, 1 red (add --db-only for store-only candidates: rows+schema, no meta/api)
python3 -m tests.parity baseline --monitor BIN --out DIR  # capture a monitor's baseline twice, diff → green = reproducible
python3 -m tests.parity stub                   # serve fixtures standalone (prints URL until killed); store-only parity runs harvest against it
python3 -m unittest discover -s tests -t .    # harness tests (drive the Rust binary; build it first: cargo build in src-tauri)
```

The harness appends `--basalt-url/--db/--port/--tick` to the monitor command;
`--monitor` is required and names the monitor to drive (today: the Rust binary —
same flag names assumed, see docs/future-work.md if they drift). Mode flags go
through repeatable `--monitor-arg` (e.g. `--monitor-arg=--headless` — since
ticket #18 bare invocation launches the desktop shell, so headless parity must
ask for it).

## Bundle layout

- `api/{snapshot,history,turns,db,prune_estimate,prune}.json` — the six-route JSON API
  (`history` uses `window=3600` for a deterministic envelope; the prune routes use `before=0`)
- `db/ticks.json`, `db/turns.json` — full rows in schema order
- `db/schema.json` — `PRAGMA table_info` columns + `sqlite_master` index SQL
- `meta.json` — run info + fixture SHA-256s; never compared, but a fixture mismatch fails the diff

## What the diff tolerates

Run-dependent artifacts are normalized away (two correct runs never agree on them):
wall-clock timestamps (`ts`, `now`, `last_ok_at`, `age_s`, `oldest_ts`, `newest_ts`,
history bucket `t`), file sizes, and tick counts that vary with run duration. Tick
rows are deduped — against static fixtures every tick shares one value row.

The ADR-0002 reserved seams are whitelisted: `node` columns (rows and schema),
composite PKs, the additive `node_name` API field, and the `meta` table. Everything
else is exact: shared column types/defaults/notnull, every API value, index SQL.

Comparison is structural (parsed JSON), not raw bytes: dict key order and int/float
spelling (`1` vs `1.0`) do not fail the diff; values do.

## Fixtures

`fixtures/` are recorded responses from a live Basalt v0.10.0 (2026-12-20).
`metrics.prom` carries one documented enrichment — `basalt_queue_refused_total`,
which Basalt emits only when queue limits are configured (see the NOTE line in the
file) — so all 35 consumed families and the five label slices are covered, enforced
by `test_stub_basalt.py`.
