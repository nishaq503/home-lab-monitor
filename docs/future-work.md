# Future work

- **systemd user service** — run the monitor at login so history never gaps
  while Basalt serves:

  ```ini
  # ~/.config/systemd/user/local-llm-monitor.service
  [Unit]
  Description=local-llm-monitor dashboard
  After=network.target

  [Service]
  WorkingDirectory=%h/Projects/local-llm-monitor
  ExecStart=%h/Projects/local-llm-monitor/run.sh
  Restart=on-failure

  [Install]
  WantedBy=default.target
  ```

  then `systemctl --user enable --now local-llm-monitor`.

- **Own git repo** — `git init` here; `.gitignore` already excludes `data/`
  and `.venv/`; commit `uv.lock` when uv generates it.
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
  `gh api -X PUT repos/nishaq503/local-llm-monitor/branches/main/protection`
  when moving to a PR-based flow.
