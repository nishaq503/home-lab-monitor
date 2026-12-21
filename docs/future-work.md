# Future work

- **systemd user service** — run the monitor at login so history never gaps
  while Basalt serves. The desktop app's start-at-login (tray checkbox,
  ticket #20) covers the GUI case via XDG `.desktop`; this manual unit
  remains for headless/CLI runs (spec #13 keeps systemd mode out of the
  app):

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
  API and DB rows/schema; `api_matches_python_baseline` (#17) now drives the
  `--headless` binary through the capture runner in CI. The error contract
  (404/400/500 JSON shapes) and static-asset byte parity are still outside
  the harness — pinned by the Rust server's unit tests instead. Trigger:
  before the retirement gate (spec #13 contract 3), decide whether to extend
  the harness to error/static bytes or keep them Rust-side.
- **Harness CI gating** — wired at #16, completed at #17: the `python` CI job
  runs unittest discover; the `rust` job's `cargo test` includes
  `src-tauri/tests/parity.rs` — `harvest_matches_python_baseline` (store-only,
  `--db-only`) and `api_matches_python_baseline` (drives the `--headless`
  binary through the capture runner, full-bundle diff). The six-route API half
  is now automated in CI. Trigger: none open.
- **Monitor CLI flag coupling** — the Rust config loader (ticket #15)
  pins the flag surface: Python-era names kept (`--basalt-url`, `--db`,
  `--port`, `--tick`), new keys join (`--host`, `--node-name`,
  `--cors-origin`, `--http-timeout`, `--engine`); the key↔flag table
  lives in the `src-tauri/src/config.rs` module docs. #17's `--headless`
  binary landed and `api_matches_python_baseline` drives it through the
  capture runner; the injected flags (`--basalt-url/--db/--port/--tick`)
  match `parse_flags` exactly — no drift, no `capture.py` change needed.
  Trigger: if flag names drift in a later ticket.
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
- **Bind-time host validation** — decided at #17: fail loudly. The config
  loader honors any non-empty `host` and raises the non-loopback signal; an
  unparseable host or a held port is not degraded to the default —
  `Server::bind` returns `ServerError::Bind`, the entry point propagates it,
  and the runtime prints it to stderr and exits non-zero (an explicitly given
  host is honored or the run is rejected, matching `parse_flags`' argparse
  semantics). Trigger: none open.
- **Dashboard asset relocation** — the server embeds the frozen dashboard at
  compile time from `home_lab_monitor/web/` (`include_bytes!` in
  `src-tauri/src/server.rs`), so the Rust binary is coupled to the Python-era
  asset tree. Move the assets under `src-tauri/` when Python is retired.
  Trigger: #24 (Python retirement).
- **CORS not served** — the `--cors-origin` config key (ticket #15) is parsed
  but the server emits no `Access-Control-Allow-*` headers; the dashboard is
  same-origin only. Cross-origin serving is a Hub-era concern (ADR-0002
  reserves the seam). Trigger: when a Hub ticket needs cross-origin dashboard
  access.
- **No graceful shutdown** — the `--headless` binary installs no SIGTERM
  handler; the process dies on the signal (the Python-era entry shut the
  server down cleanly). Fine for the parity harness (which SIGTERMs and
  reaps) and for systemd (`Restart=on-failure`); add a shutdown signal if a
  clean DB flush/close on stop ever matters. Trigger: the systemd user
  service item above, or a crash-safe-stop requirement.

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
- **Re-shown window may not take focus** — the tray "Show" and the
  single-instance handoff both call `show()` + `set_focus()`
  (`gui::show_main`), but tao skips the focus request while the window
  still reports hidden — the show request may not have been applied by
  the event loop yet — so a re-shown window can appear without keyboard
  focus (unverified: no hidden→shown observation on this machine).
  Trigger: a user report that the re-shown window is not focused; the
  fix is a focus retry after the map round-trip or compositor-side
  activation.
- **Windows autostart registration mode** — verified at #20: the plugin
  (tauri-plugin-autostart 2.7.0 over auto-launch 0.6.1) exposes no
  Windows enable-mode setter and defaults to `Dynamic` — HKLM Run first,
  HKCU Run on access-denied — with the StartupApproved blob written on
  either path. A per-user, non-elevated install (the NSIS target) always
  lands on HKCU, matching the spec's mechanism; an elevated process would
  register system-wide instead. Pinning `CurrentUser` would mean dropping
  the plugin for `auto-launch` directly. Trigger: a report of HKLM
  (all-users) registration, or an elevation requirement for the monitor.
- **Command-signature clippy noise** — every `#[tauri::command]` takes
  `app: tauri::AppHandle` by value (tauri injects it via a by-value
  `CommandArg` impl), so `cargo clippy` pedantic-warns
  `needless_pass_by_value` six times in `src-tauri/src/gui.rs`; clippy's
  `&AppHandle` suggestion does not compile. String/bool args were switched
  to `&str`/Copy to clear their warnings. Trigger: tauri growing reference
  injection, or the lint-policy item settling command signatures.

- **PKGBUILD builds the checkout in place** — `source=()` + `$startdir` so
  `makepkg -si` works from a clone with no tag yet; pkgver is derived from
  src-tauri/Cargo.toml. This is not an AUR-style tag-archive PKGBUILD (AUR is
  out of scope for spec #13). Trigger: an AUR submission request — switch
  `source` to the GitHub tag archive and add sha256sums.
- **rpm dependency names are Fedora-flavored** — the bundler declares
  `webkit2gtk4.1` + `libayatana-appindicator-gtk3` (Fedora naming); other rpm
  distros may name the appindicator library differently or need EPEL. Trigger:
  a report of rpm install failure off Fedora — map per-distro package names.
- **Artifact actions pinned to a deprecated Node runtime** — the release
  workflow's `actions/upload-artifact@v4` / `download-artifact@v4` run on
  deprecated Node 20 and the runner force-migrates them to Node 24. They work
  today; the compatibility shim will eventually go away. Trigger: the actions
  fail on a workflow run, or a maintained major ships — bump the pins in
  `.github/workflows/release.yml`.
- **Release-notes template is static** —
  `packaging/release-notes-template.md` repeats the per-OS unsigned
  first-launch steps on every release (issue #22); its platform list is
  only as current as the last edit. Trigger: adding or removing a
  platform artifact — update the template in the same commit.
- **macOS runner label pin rots** — the first `v0.1.0` run died at queue
  time: `macos-14` was retired 2026-11-02, so `build-macos` never got a
  runner ("configuration not supported"). Bumped to `macos-26` (arm64,
  current). Trigger: the next macOS image retirement (macos-15/26 will
  follow) — bump the pin, or switch to floating `macos-latest` if it
  recurs.

- **Footprint trend unverified on a real runner until the first
  `main` run** — GitHub cannot dispatch a workflow that is not on the
  default branch, and the schedule fires from `main` only, so the
  nightly job (ticket #23) first executes after integration/issue-13
  lands. Local verification covers the sampler (unit tests), the
  record-step git plumbing (self-test against a throwaway remote), and
  the packaged app under Xvfb with a watcher-less session bus; the
  runner-side pieces stay unverified until then: the ubuntu-22.04 apt
  set, tauri-action, jq, and the app surviving Xvfb + no
  StatusNotifierWatcher on that image (the tray must stay invisible,
  not crash). Trigger: the first scheduled run on `main` — confirm the
  `footprint-trend` branch received its first two lines; a launch
  failure there means the app does not tolerate the SNI-less
  environment (fix: stub watcher or tolerate-and-record).
- **Footprint sampler is Python** — `scripts/footprint.py` is
  stdlib-only Python, matching the parity-harness era; it retires with
  the backend. Trigger: #24 (Python retirement) — port the sampler to
  Rust or shell in the same ticket.
