# Future work

- **systemd user service** — run the monitor at login so history never gaps
  while Basalt serves:

  ```ini
  # ~/.config/systemd/user/home-lab-monitor.service
  [Unit]
  Description=home-lab-monitor dashboard
  After=network.target

  [Service]
  WorkingDirectory=%h/Projects/home-lab-monitor
  ExecStart=%h/Projects/home-lab-monitor/run.sh
  Restart=on-failure

  [Install]
  WantedBy=default.target
  ```

  then `systemctl --user enable --now home-lab-monitor`.

- **Counter resets** — Basalt's cumulative counters restart when Basalt
  restarts; charts of raw counters dip. Store per-tick deltas or detect
  resets and rebaseline.
- **PCIe share** — Basalt's `/metrics` JSON carries `requests[].pcie_share`
  and per-GPU `pcie_rx_mb`/`pcie_tx_mb` history; not collected yet. The
  server-console `done` line's `pcie=` share is the same number per request.
- **Conversation grouping** — `/api/monitor` records carry no session id.
  If Basalt adds one, group turns by conversation instead of flat order.
- **Histograms** — Basalt exposes TTFT / queue-time / request-duration
  histograms; only per-turn TTFT and wall clock are stored today. Quantile
  panels would need histogram parsing.
- **Conversation-cache disk tier** — `basalt_conversation_disk_*` metrics
  appear when `--conversation-cache-disk-mib` is enabled; not collected.
- **Branch protection on main** — CI runs the hooks on every push and PR but
  nothing _requires_ them green yet; enable protection (required status check
  on the `prek` job) via repo settings or
  `gh api -X PUT repos/nishaq503/home-lab-monitor/branches/main/protection`
  when moving to a PR-based flow.
- **Parity-harness coverage gaps** — the harness captures the six-route JSON
  API and DB rows/schema, but not the error contract (404/400 JSON shapes) or
  static-asset byte parity. Trigger: when the first Rust slice lands, or
  before the retirement gate (spec #13 contract 3).
- **Harness CI gating** — wired at #16: the `python` CI job runs unittest
  discover; the `rust` job's `cargo test` includes `src-tauri/tests/parity.rs`,
  which harvests from the stub Basalt, persists via the Rust store, and diffs
  `db/` rows + schema against the baseline (`--db-only`). The six-route API
  half of the diff stays manual until the Rust server exists. Trigger: #17.
- **Monitor CLI flag coupling** — the Rust config loader (ticket #15)
  pins the flag surface: Python-era names kept (`--basalt-url`, `--db`,
  `--port`, `--tick`), new keys join (`--host`, `--node-name`,
  `--cors-origin`, `--http-timeout`, `--engine`); the key↔flag table
  lives in the `src-tauri/src/config.rs` module docs.
  `tests/parity/capture.py` needs no change yet — nothing Rust consumes
  the flags until the binary lands. Trigger: when #17's `--headless`
  binary exists, drive it through the capture runner and adapt the flag
  injection if names drift.
- **Baseline staleness** — `tests/parity/baseline/` pins today's Python
  behavior; any legitimate Python monitor fix requires re-baselining
  (`rm -rf tests/parity/baseline && uv run python -m tests.parity baseline`).
  Trigger: any Python backend behavior change before retirement.
- **Rust CI gating** — wired at #16: the `rust` job runs `cargo fmt --check`,
  `cargo clippy`, and `cargo test` (unit + doc + parity harness) in
  `src-tauri`. Still open: the gate is default-targets only —
  `cargo clippy --all-targets` errors on test-setup `expect` (the preset
  denies it on every target) and pedantic-warns on `assert_is_empty` style
  checks in tests. Trigger: settle the test-lint policy (exempt test code
  from the preset, restructure the setups, or relax it) before the
  retirement gate.
- **Bind-time host validation** — the config loader honors any non-empty
  `host` and raises the non-loopback signal; a host that does not parse
  as an address is not rejected at config time and would surface as a
  bind failure instead. Trigger: when #17's server lands, decide whether
  unparseable hosts degrade to the default with a warning at config time
  or fail loudly at bind time.

- **Hub transport fog** — the Hub is expected to reach Nodes over the LAN
  or through SSH tunnels; transport, token auth, and Node discovery are
  Hub-era decisions (ADR-0002) that appear in no ticket today. Trigger:
  when a Hub ticket is filed.
- **Hub-era store bridge** — v1 keeps sync rusqlite: the Hub's merge load
  (N Nodes × 1 Hz) is a trivial single-writer SQLite workload; the Hub's
  concurrency lever is the pull loop, not the driver. If that loop ever
  goes async, bridge with tokio-rusqlite or `spawn_blocking` rather than
  migrating drivers — the `Store` API and parity harness are
  driver-agnostic. Trigger: the Hub pull-loop concurrency decision.
