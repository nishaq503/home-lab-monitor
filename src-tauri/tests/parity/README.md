# Stub-Basalt parity harness

The repo's first test pattern (ticket #14, spec #13): a stub Basalt serves recorded
responses, the monitor runs as a black box against it, and the diff runner compares
only observable outputs. Every port slice gated on this; since the Python retirement
(#24) it is the regression suite (ADR-0001 byte-parity contract, ADR-0002 whitelist).
The baseline was re-captured from the Rust binary at #66 (engine-keyed tick
contract); Python-era bytes before that.

## Usage

The harness is a Rust test suite — issue #54 ported it off Python (zero
Python in the test/CI path); run it from the repo root:

```sh
cargo test --manifest-path src-tauri/Cargo.toml   # parity + diff + stub + footprint tests
```

- `tests/parity.rs` — harvests one pass from the stub through the collector
  and store and diffs `db/` against the committed baseline; then drives the
  app binary (`--headless`) through the capture runner and diffs the full
  bundle.
- `tests/parity_diff.rs` — the diff runner's own tests: two real captures
  are green; mutations (values, schema, API fields, fixtures) are red;
  ADR-0002 seams stay whitelisted.
- `tests/stub_basalt.rs` — fixture fidelity: the stub serves the recorded
  bytes; the fixtures cover every family and label slice the collector
  consumes.
- `tests/footprint.rs` — the footprint sampler (`sample`/`measure` binary
  subcommands) against a fake procfs tree.

The capture runner (`tests/common/capture.rs`) appends
`--basalt-url/--db/--port/--tick` to the monitor command; the monitor list
names the binary to drive (today: the app binary with `--headless` — since
ticket #18 bare invocation launches the desktop shell, so headless parity
must ask for it; flag-drift risk lives in docs/future-work.md). The API
parity run isolates `XDG_CONFIG_HOME` so a system `config.toml` cannot leak
in. The stub also runs standalone —
`home-lab-monitor stub --fixtures fixtures/` prints its URL until killed
(the nightly footprint workflow drives the app against it).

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
rows are deduped — against static fixtures every tick shares one value row. The
history `events` payload's counter _values_ are normalized to null too: the static
stub's constant counters make every post-first delta 0, but whether the window's
first tick shares a bucket with the rest is wall-clock phase — so the `events`
_shape_ (every bucket carries every counter key, plus the additive
`engine_restarts` restart count, #90) is the parity contract, and the sums
are unit-tested in `store.rs`.

The reserved seams are whitelisted: ADR-0002 — `node` columns (rows and schema),
composite PKs, the additive `node_name` API field, and the `meta` table; ADR-0005 /
#59–66 — the `engine` column, the additive quantile columns, and the snapshot's
engine-keyed `ticks` map. Everything else is exact: shared column
types/defaults/notnull, every API value, index SQL.

Comparison is structural (parsed JSON), not raw bytes: dict key order and int/float
spelling (`1` vs `1.0`) do not fail the diff; values do.

## Fixtures

`fixtures/` are recorded responses from a live Basalt v0.10.0 (2026-12-20).
`metrics.prom` carries one documented enrichment — `basalt_queue_refused_total`,
which Basalt emits only when queue limits are configured (see the NOTE line in the
file) — so all 35 consumed families and the five label slices are covered, enforced
by `tests/stub_basalt.rs`.
