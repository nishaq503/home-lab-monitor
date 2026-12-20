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
- **Harness CI gating** — baseline/diff is a manual command
  (`uv run python -m tests.parity baseline`). Trigger: when the second port
  slice lands, wire `unittest discover` plus a diff-against-baseline into CI.
- **Monitor CLI flag coupling** — the capture runner passes the Python-era
  flags (`--basalt-url/--db/--port/--tick`); the Rust config surface may add
  or rename (`--node-name`, `--engine`, `--cors-origin`). Trigger: when the
  Rust config ticket lands — adapt the flag injection in
  `tests/parity/capture.py` if the names drift.
- **Baseline staleness** — `tests/parity/baseline/` pins today's Python
  behavior; any legitimate Python monitor fix requires re-baselining
  (`rm -rf tests/parity/baseline && uv run python -m tests.parity baseline`).
  Trigger: any Python backend behavior change before retirement.
