# Future work

- **systemd user service** — run the monitor at login so history never gaps
  while Basalt serves. The desktop app's start-at-login (tray checkbox,
  ticket #20) covers the GUI case via XDG `.desktop`; this manual unit
  remains for headless runs (spec #13 keeps systemd mode out of the
  app):

  ```ini
  # ~/.config/systemd/user/home-lab-monitor.service
  [Unit]
  Description=home-lab-monitor dashboard
  After=network.target

  [Service]
  ExecStart=%h/Projects/home-lab-monitor/src-tauri/target/release/home-lab-monitor --headless
  Restart=on-failure

  [Install]
  WantedBy=default.target
  ```

  then `systemctl --user enable --now home-lab-monitor`.

- **Counter-reset safety — landed (#75), ratio re-warm guard still open** —
  `store::counter_deltas` is the one reset-safe delta mechanism (uptime-drop
  re-baselines all counters, negative per-counter delta re-baselines that
  counter, straddling window → null); `/api/history` now carries a per-bucket
  `events` SUM payload and the dashboard pressure chart / banner read it. Two residuals:
  (1) the minimum-sample re-warm guard for ratio panels (`cache_pct` /
  `draft_acc_pct` / `expert_hit_pct`) is deferred by spec #57 — hold time damps
  post-restart noise but a ratio can still compute from a handful of post-
  restart samples; Trigger: a ratio rule (#89) fires spuriously right after an
  engine restart → add the min-sample guard there. (2) `event_counts` walks
  every raw tick in the window per `/api/history` call (a second full scan
  beside the AVG query); Trigger: history latency grows with retention or tick
  cadence → pre-aggregate deltas at write time or cache the walk.
- **PCIe share** — Basalt's `/metrics` JSON carries `requests[].pcie_share`
  and per-GPU `pcie_rx_mb`/`pcie_tx_mb` history; not collected yet. The
  server-console `done` line's `pcie=` share is the same number per request.
- **Conversation grouping — frontend seam shipped (#78), backend half waits
  on Engine ask A2** — `/api/monitor` records carry no session id, so the
  Turns surface renders flat turn order with a blocked note. The dashboard
  already groups by `session_id` when a turn carries one (app.js
  `turnsTableHtml`; nulls stay flat after the groups) — inert until the API
  carries the field. The backend half was deliberately not built speculatively
  (A2 is external, its wire field names are unpinned, and the migration +
  parity re-capture below would land all-NULL columns this wave). When Basalt
  ships A2 (client session id + OpenAI response id per turn, null when
  absent), complete it: (1) `collector.rs` `turn_row` reads `session_id` /
  `response_id` from the monitor turn object — field names per Basalt's A2
  implementation; (2) `store.rs`: `Turn` + `TURN_COLUMNS` gain the two
  nullable columns, bump `MIGRATION_VERSION`, add an additive
  `ALTER TABLE turns ADD COLUMN` step for existing DBs (turns PK stays
  `(node, id)`); (3) `/api/turns` is additive automatically (serde);
  (4) re-capture the parity baseline (schema dump, turns rows, `api/turns`)
  per `tests/parity/README.md`. Grouping then activates with no frontend
  change. The response id also preserves the exact join to harness JSONL for
  Family 7 (#108). Trigger: Basalt ships A2 → implement the path above;
  grouping requested before A2 → omp JSONL stays rejected (spec #57 Family 3:
  no join key, harness coupling, coverage).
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
- **Harness CI gating** — wired at #16, completed at #17, restructured at
  #24, Rust-completed at #54: the CI `prek` job runs `prek run --all-files`
  — the `cargo-test` hook carries the whole harness (`src-tauri/tests/`):
  `parity.rs` (`harvest_matches_baseline`, store-only `--db-only`,
  and `api_matches_baseline` driving the `--headless` binary through
  the capture runner for a full-bundle diff), plus `parity_diff.rs`,
  `stub_basalt.rs`, and `footprint.rs`. The Python self-tests step is gone:
  zero Python in the test/CI path (#54). Trigger: none open.
- **Monitor CLI flag coupling** — the Rust config loader (ticket #15)
  pins the flag surface: Python-era names kept (`--basalt-url`, `--db`,
  `--port`, `--tick`), new keys join (`--host`, `--node-name`,
  `--cors-origin`, `--http-timeout`, `--engine`); the key↔flag table
  lives in the `src-tauri/src/config.rs` module docs. #17's `--headless`
  binary landed and `api_matches_baseline` drives it through the
  capture runner; the injected flags (`--basalt-url/--db/--port/--tick`)
  match `parse_flags` exactly — no drift, no capture-runner change needed.
  Trigger: if flag names drift in a later ticket.
- **Baseline staleness** — `src-tauri/tests/parity/baseline/` pins the
  monitor's observable outputs (captured in the Python era; the Rust binary
  diffs green against it at retirement #24 and keeps doing so as the
  regression suite). An intentional behavior change requires re-baselining:
  capture a fresh bundle from the Rust binary, diff it against the old
  baseline expecting only the intended change, then replace the baseline
  directory. The Python-era `capture`/`baseline` CLI did not port — #54
  scoped the harness to the test path — so re-baselining means a throwaway
  `cargo test` invocation around `tests/common/capture.rs`'s `capture_bundle`
  (or a small `capture` subcommand if this becomes routine). Trigger: any
  intentional monitor behavior change.
- **Rust CI gating** — restructured at #24: the gates live in the prek hooks
  (`cargo-fmt`, `cargo-clippy`, `cargo-test`) that the CI `prek` job runs;
  the standalone `rust` job is gone. Settled: clippy stays default-targets
  only — test code keeps `expect()` as test idiom, and `--all-targets` would
  require per-site `#[expect(..., reason)]` across every test function (the
  preset denies both `expect_used` and `allow_attributes`). Trigger: a
  future policy that wants tests linted under the preset.
- **Bind-time host validation** — decided at #17: fail loudly. The config
  loader honors any non-empty `host` and raises the non-loopback signal; an
  unparseable host or a held port is not degraded to the default —
  `Server::bind` returns `ServerError::Bind`, the entry point propagates it,
  and the runtime prints it to stderr and exits non-zero (an explicitly given
  host is honored or the run is rejected, matching `parse_flags`' argparse
  semantics). Trigger: none open.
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
- **Host allowlist is vacuous on wildcard binds** — the #58 gate lets
  every Host through when `host = "0.0.0.0"` (or `::`): the interface
  names such a bind serves are not enumerable, and ADR-0003 already
  warns that bind has no auth. DNS rebinding (T2) therefore stays open
  on wildcard binds; loopback and specific-address binds are fully
  gated. Trigger: Hub ingest/listener work (#31) or a LAN-exposure
  decision introduces real non-loopback binds — allowlist the
  machine's interface addresses then.
- **Quantile column names settled at #66** — the nine additive tick columns
  landed as `ttft_p50`…`e2e_p99` (#59 coin-flip); the #66 contract review
  kept them: they mirror the spec vocabulary (TTFT/TPOT/e2e × p50/p90/p99)
  and the parity harness whitelists them by name
  (`store::QUANTILE_COLUMNS`). Trigger: #94 (population) wants different
  vocabulary or units — rename then, while the columns are still NULL and
  no consumer exists; after Hub merge (#31) depends on the names a rename
  becomes a migration.

- **Engine id vocabulary is a #60 coin-flip** — the registry landed as
  `basalt`, `ollama`, `llama.cpp`, `llama.cpp-router`, `vllm`, `sglang`
  (lowercase product names; the spec #57 poll plan names the engines but
  pins no ids, and GLOSSARY has none). Ids ride the tick PK as strings, so
  a rename is free until user configs or DB rows carry the old spelling.
  Trigger: #86 (llama.cpp collector) or #67 (settings UI) needing a
  different spelling — rename before configs/data exist, then treat as a
  migration.
- **Remaining non-Basalt engines validate but cannot collect yet** —
  #60 extended the registry to all six spec engines, and #74's fan-out
  constructs a collector for every declared Engine at startup, so a
  collector-less Engine refuses the whole run — `create` answers
  `CollectorError::NotImplemented`, naming the Engine honestly (a
  declared Engine is never silently dropped, ticket #60's rule).
  Ollama landed in #85, llama.cpp in #86, vLLM in #87. Trigger: #88 —
  land the last collector (sglang).
- **Ollama throughput/latency are a documented gap; GPU state is
  startup-static** — #85's collector polls the shipping surface only
  (`/api/ps`, `/api/tags`, `/api/version`); Ollama has no `/metrics`
  (PR ollama/ollama#16998 unmerged — standalone watch #56), so the
  tick's throughput/latency/KV/hardware columns stay NULL — never an
  error, never engine-down. `gpu_used` carries the loaded models'
  `size_vram` sum; device-level GPU totals stay NULL. And Ollama
  discovers GPU backends at its own server startup only (#48): a
  backend install (`ollama-cuda`) needs an Ollama restart before
  `size_vram` reflects it — the monitor polls passively, never probes.
  Trigger: #16998 merges (watch #56) → map the Prometheus families
  then; or a management restart verb lands (#39/#40 family) → the
  post-install restart rides it.
- **Settings/wizard still merge-save the legacy `basalt_url` key** —
  ticket #19's `merge_general` writes `basalt_url` + `node_name`; against
  an `[[engines]]` file the legacy key is ignored with a warning (the
  array wins), so the settings window's URL edit is a no-op for
  `[[engines]]` users until the UI writes entries itself. Trigger: #67
  (settings UI + wizard rework).
- **Engine flags override only the first entry** — `--engine`/
  `--basalt-url` are shorthand for a sole entry (spec #57); against a
  multi-entry `[[engines]]` file they override entry 0 (a flag-induced
  duplicate id refuses like a file duplicate). Per-entry flag syntax is
  deliberately not built. Trigger: a user need for per-engine flags, or
  #67 settling multi-engine editing in the UI.
- **Tier headings carry no keys** — settled at #62: the #61 nav tiers
  (Core/Operational/Diagnostic) are presentational headings; the URL-synced
  view state addresses sections through the existing group keys (`data-k`,
  `row-<key>`, scroll-spy) and needed no tier keys/anchors. Trigger: a
  tier-level deep-link/collapse request.
- **Secrets store writes are in-place, not atomic** — #63's `put_*`
  truncate-and-rewrite the 0600 file directly (single-user homelab, one
  binary instance via tauri-plugin-single-instance), so a concurrent
  same-machine reader could momentarily see a partial value. Trigger: a
  multi-process reader or a remote writer touching the store — switch to
  temp-file + rename then.
- **0600 has no file-mode semantics off Unix** — on Windows the store's
  files inherit the parent directory's ACLs; at-rest protection leans on
  FDE + home-dir permissions (ADR-0007's baseline). Trigger: the first
  Windows deployment of a fleet machine.
- **The store holds key material; it never generates it** — no crypto
  dependency landed with #63: ed25519 pairs are produced externally
  (ssh-keygen) or by the provisioning tickets and handed to
  `put_node_key`/`put_box_key`/`put_authorized` as values. #64 landed
  the Node-client half: `ssh::generate_keypair` shells out to the system
  ssh-keygen (named-dependencies constraint — no crypto crate). Trigger:
  #93/#102 box-key generation — same ssh-keygen route, or an ed25519/
  ssh-key crate if that constraint ever changes.
- **Host-key pinning is manual per Node** — #64 replaced TOFU with
  out-of-band fingerprint delivery (console-read fingerprint vs the
  network-captured key line; a mismatch refuses the pin, and every
  connection uses the pinned file as its only host-key source). Fleet
  scaling repeats the delivery per Node; a host CA with short-lived
  certificates (and KRL revocation) would automate it. Trigger: fleet
  size where per-Node fingerprint delivery hurts, or a Node re-key event.
- **Key injection needs one-time access on the dedicated account** —
  #64's Hub-executed injection (ssh-copy-id equivalent) rides a one-time
  key already authorized as the SSH user; password bootstrap is not
  possible (no sshpass under the named-dependencies constraint), so
  password-only Nodes fall back to the manual-paste path. Trigger: a
  Node that cannot grant any key-based one-time access.
- **Provisioning does not roll back** — a failure after the pin/store
  steps (e.g. the injection ssh call) leaves the minted key stored and
  the host key pinned; re-provisioning overwrites both, so state
  converges. Trigger: a UI flow needing atomic provision-or-nothing.
- **Remote output encoding stops at the transport** — #64's
  `encode_remote_output` (lossy UTF-8, control chars mapped to U+FFFD)
  keeps escape/NUL bytes out of logs and error strings; the rendering
  surface must still HTML-escape at render time. Trigger: #106 (the
  management UI) wiring remote output into the web view.
- **SSH port is fixed at 22** — the hardened argument set carries no
  `-p`; Nodes are reached on the default port. Trigger: a Node that must
  listen elsewhere.
- **No live sshd in the test path** — #64 verifies pinning and injection
  against the real ssh client (dead endpoint, flag posture, keygen
  fingerprint cross-check) but no test stands up an sshd; the full loop
  (restrict line honored, forced command) lands with #72's Dispatcher.
  Trigger: #72.
- **Bridge question re-post covers child crashes only** — #65 re-posts
  questions pending at an omp child crash (the supervisor is alive to
  see them); an app-level crash between a question and its recovery
  drops the in-memory pending set, so nothing re-posts. Trigger: a
  missed re-post reported after an app (not child) crash → persist
  pending questions to the Bridge state file.
- **omp frame knowledge is version-pinned, not schema-pinned** — the
  published wire-schema URL 404s (#52); #65's frame handling (ready →
  get_state → `data.sessionId`/`data.sessionFile`, inform-only
  `setStatus` et al., settle-clears-pending) was verified live on
  v19.8.6 and smoke-checked on v19.8.10. Trigger: an omp version change
  on any Node → re-run the #52 probe suite before upgrading.
- **Ask-tool form HTML reaches the sink raw** — #65's RecoverySink
  passes the `extension_ui_request` frame (form HTML included) through
  unrendered; HTML → chat rendering is #73's Slack transport. Trigger:
  #73 implementation.
- **Snapshot `tick`/`monitor` frozen fields are the primary Engine** —
  #74's fan-out landed: the frozen `monitor` keys and `tick` field keep
  their meaning as the first configured Engine's state; the additive
  engine-keyed `ticks` map (#66) and the additive `monitor.engines`
  liveness map (#74: up/last_ok_at/age_s/error per Engine) carry every
  Engine's data, and the frozen frontend renders the primary's only
  (#101's engine-scope quantile tiles read the primary's tick columns —
  same frozen meaning).
  Trigger: #85 (first non-Basalt collector) — the first working
  multi-Engine config makes per-engine ticks and liveness worth
  surfacing in the dashboard.
- **Tray liveness line shows the primary Engine under a hardcoded
  "Basalt" label** — #74's fan-out polls every declared Engine (one
  thread each), but the tray line still reads the primary Engine's
  snapshot; until #85 a working config is single-Basalt-only, so the
  label stays accurate. Trigger: #85 (first non-Basalt collector) →
  per-engine tray liveness lines.
- **Engine liveness path map is provisional** — `collector::liveness_path`
  (the wizard/settings "Test connection") hardcodes the cheapest
  always-on endpoint per Engine until the per-engine collectors own
  endpoints. Trigger: #85–88 land collectors.
- **Comments inside a replaced `[[engines]]` block do not survive a
  settings save** — #67's `merge_general` replaces the whole block (the
  UI owns entry order and count); hand-written comments inside it are
  lost, everything else stays verbatim. Trigger: comment-loss reports →
  per-entry surgery.
- **Wall percentile tiles see only the newest 150 loaded turns** — #68
  computes wall p50/p90/p99 client-side from `/api/turns?limit=150`
  inside the selected window; on a busy node whose 150-turn span is
  shorter than the window, p90/p99 silently cover less than the window.
  Trigger: windowed tiles disagree with operator expectation on a busy
  node → raise the fetch limit toward the server cap (500) or add
  server-side windowing to `/api/turns`.
- **Queue-time quartet waits on Engine ask A1** — #68 renders the
  queue-time percentiles area as a "blocked on Engine" panel; the
  quartet itself needs per-turn queue wait (s) in the ring records.
  Trigger: A1 lands → replace the panel with p50/p90/p99 tiles from
  the stored field.
- **TTFT p99 tile sparkline draws nothing** — `spark: tt.slice(-80)`
  passes bare numbers to `sparkline()`, which reads `[t, v]` pairs, so
  the svg stays empty (pre-existing, not #68's). Trigger: next
  sparkline work → pass `[started_at, first_token_s]` pairs.
- **Turn waterfall has no queue phase** — #69's more-info dialog shows
  prefill + decode only; queue wait is not in the ring records (#32
  flagged it unverified). Trigger: Engine ask A1 lands → add the queue
  phase to the dialog waterfall.
- **Turns-surface marking keys on the `basalt` Engine id** — #69 marks
  the Turns surface when the snapshot's `ticks` map has no `basalt`
  key; #101 extended the same mark to every turn-derived surface
  (per-turn charts, phase means, token histograms, the Turns row) and
  the external Engine's quantile tiles render from #94's columns — the
  keying stays: a configured-but-not-yet-recording Basalt shows "no
  data yet" rather than the mark, because it can still record turns.
  Trigger: a turn surface starts depending on a non-Basalt field →
  revisit the keying.
- **External Engines' wall quantile tiles render from the e2e columns**
  — #101 maps the wall p50/p90/p99 tiles onto the `e2e_p50/p90/p99`
  tick columns for external Engines (vLLM/SGLang end-to-end request
  latency is per-request wall clock), labelled "· cumulative" because
  the columns are cumulative-since-start while the Basalt tiles are
  windowed. Trigger: an Engine's e2e family diverges from wall-clock
  semantics, or windowed external quantiles land (histogram wave 2) →
  remap or relabel.
- **Per-chart visibility ids are group+index based** — #70 stores hidden
  panel ids (`ch-<group>-<i>`) in localStorage; reordering or re-counting a
  group's charts shifts indices, so saved visibility orphans (panels come
  back visible). Trigger: a ticket reorders a group's chart list → switch
  the id to a title slug.
- **Wave motion policy vs. #61's smooth nav scroll** — #71 verified the wave
  ships no CSS animation/transition/keyframes (the kiosk toggle is an instant
  class swap), but the sidebar nav's `scrollIntoView` still uses
  `behavior: "smooth"` (#61) — ungated motion. Trigger: the motion policy is
  enforced wave-wide, or `prefers-reduced-motion` support lands → gate or drop
  the smooth scroll.
- **Dispatcher version check doubles SSH sessions per verb** — #72's
  `HubDispatcher::call` runs the version-handshake session before the verb
  session (one request per SSH session is the structural rule, ADR-0008),
  so every management verb costs two LAN ssh sessions. Trigger: management
  latency hurts on a real fleet → cache the pin check with a TTL, or let
  the envelope carry the Hub's protocol version for a node-side check.
- **kill/restart is Linux-only and same-uid** — #72 discovers engine
  processes through `/proc` and signals only same-uid processes (no sudo,
  #38 blast radius); engines under system management (e.g. Ollama's system
  unit, foreign uids) answer an honest refusal. Trigger: a Node runs
  engines as system units and the user wants Hub-driven restart → design
  the exact-unit `Cmnd_Alias` NOPASSWD sudoers entry ADR-0008 allows, or
  move the engines to user units.
- **Download host allowlist is the exact pair** — #72 freezes
  `huggingface.co` + `registry.ollama.ai` (no wildcards, no ports); CDNs
  (`cdn-lfs…`) are resolved by the native tools, never user input.
  Trigger: #81's download or a mirror need needs another host → widen the
  allowlist in `dispatcher.rs` (a protocol-level change per ADR-0008).
- **Hub-side Dispatcher loop untested against live sshd** — #72's seam
  tests cover envelope construction, response parsing, the version pin
  store, and the mismatch refusal; the ssh transport loop (`call` over
  `HubSsh::run`) has no live-sshd test. Trigger: the first live
  Node management run → smoke provision → `pin_version` → `call` against
  a real Node.
- **Question-thread registry is recorded at open, not discovered** —
  #73's `SlackTransport::record_question_thread` is the seam crash
  recovery re-posts through; #104 records each interaction question's
  thread as it opens, and #107's goal→thread mapping records a delivered
  goal's thread through the same seam. Trigger: threads need discovery
  rather than open-time recording → add a poll-discovery path.
- **Repo→channel sanitization can collide** — `repo_channel` lowercases
  and maps anything outside `[a-z0-9-_]` to `-` (Slack's channel
  alphabet), so "My Repo" and "my-repo" both provision `repo-my-repo`.
  Trigger: two declared repos sanitize to the same name → the second
  create collides → suffix it or reject the duplicate at config
  validation.
- **Form HTML still leaks on the crash-recovery re-post (#104)** —
  #104 renders live interaction questions to mrkdwn (legend, numbered
  chips, "other…"); the recovery path still rides #65's
  `render_request`, which passes a form's HTML through as-is and Slack
  mrkdwn does not render it. Trigger: a crashed session's form question
  gets re-posted → render recovery re-posts through the same mrkdwn
  renderer.
- **Phase-mean queue segment is derived, not verified** — #76 computes
  queue = ttft − prefill from stored turn fields; the means can go
  negative on inconsistent records and are unverified against the
  engine's real queue wait (Engine ask A1 never landed this wave). The
  band stays hatched and labelled derived until then. Trigger: A1 lands
  (per-turn queue wait in the ring records) → swap the derived means for
  the stored field and drop the hatch flag.
- **Generation-length histogram counts `predicted_n`, not
  `completion_tokens`** — #77 buckets the Basalt ring's generated-token
  count (the turns table's "gen" column); `completion_tokens` (OpenAI-style
  usage) can differ when reasoning tokens are recorded, so the histogram and
  the more-info dialog's "completion" row can disagree on reasoning-heavy
  turns. Trigger: reasoning turns become common or a user reconciles the
  histogram against usage totals → switch the field or split reasoning into
  its own series.
- **Restart translation compares argv tokens, not served names** — #79's
  vLLM/SGLang load compares the target model against the model argument in
  the recorded launch argv; an Engine started with `--served-model-name`
  (or a user naming an alias) mismatches, and the translation would write
  the alias in as the model argument — the respawned Engine then fails to
  start. Trigger: a Node runs served-name aliases, or the Model inventory
  carries aliases → compare against `/v1/models` served ids (vLLM) /
  `/model_info` (SGLang) before translating.
- **Config-file launches still refuse the swap translation** — #79's
  restart translation needs the model argument in argv; a vLLM/SGLang
  launched with `--config` carries no model token and refuses honestly
  (pointing at `configure`). #80 landed the write + restart machinery
  (`config_history`: drift-checked `configure` write, history commit,
  `restart` verb) but did not wire it into the load translation — that
  stays #79 adapter territory. Trigger: a vLLM/SGLang Node actually
  runs config-file launches → translate via `ConfigHistory::apply` +
  restart instead of refusing.
- **vLLM wake budget is unverified against live hardware** — #79 retries
  `/wake_up` 3× at 100 ms; the OOM-fragile window on a shared card
  (spec §Corrections, #50) is unmeasured, so the budget may be too tight
  (wake fails during a busy window) or too loose. Trigger: the first live
  wake on a shared-card Node → tune attempts/backoff against the observed
  OOM window.
- **SGLang fp8 restart-risk detection is name-based** — #79 warns when the
  target model name contains "fp8" (case-insensitive); fp8 chosen via
  launch flags, or fp8 weights under a non-fp8 name, escape the warning
  (the swap still restarts — only the warning is missed). Trigger: a Node
  where fp8 is flag-determined → read the quantization from the launch args
  or `/model_info` instead of the name.
- **HF_TOKEN leak guard is shape-based Hub-side** — #80's config-history
  guard refuses content carrying the HF_TOKEN shape (`hf_` + 20+
  alphanumerics) or any secret the Hub stores (the PAT, Node keys); the
  token value itself is Node-local (ADR-0007) and can never be checked
  here, so a non-hf-shaped secret pasted into a config file (a raw
  registry API key, an Ollama token) would pass the guard and land in
  the history repo. Trigger: a Node stores a non-hf-shaped engine read
  token in its config file → extend the guard (Node-side secret-hash
  reporting, or a refuse-on-store-pattern rule).
- **Hub-side protocol changes are not gated by the version pin** — the
  pin compares the Node's reported protocol against the pin taken at
  provisioning (both Node-side), so a Hub upgraded past a Node's
  protocol (e.g. v3's `configure` path field, #80) passes the check and
  fails at first use with an honest re-provision error. Trigger: the
  first mixed-version fleet hits that error in the field → decide
  whether `check_version` should also compare against the Hub's
  `PROTOCOL_VERSION`.
- **The config-history repo is a constructor argument** — #80's
  `ConfigHistory::open(base, repo)` takes the fleet-wide gh repo from
  the caller; no config.toml/UI surface picks it yet (the PAT rides
  `HubSecrets` per #63). Trigger: the management UI (#84) or a settings
  ticket lands → add the repo selection to the config surface.
- **Download cancel + a total SSE budget** — #81 ships downloads without
  cancel (spec: out of scope): the llama.cpp router path holds the verb
  on `/models/sse` until the router's terminal event, with a per-read
  silence budget (`download::SSE_SILENCE`, 120 s) and no total budget —
  a hung router holds the SSH session until the stream dies. Trigger:
  download cancel lands → wire cancel + a total budget; until then a
  stalled download is answered by reconnecting (the resumable POST keeps
  partials).
- **Download size hint from the registry API** — `Downloads::download`
  gates on the df answer alone unless the caller supplies
  `size_bytes`; HF carries per-file sizes (`api/models/<repo>?blobs=true`)
  and the Ollama manifest the blob totals. Trigger: the management UI
  (#106) download modal lands → wire the source's size lookup into
  `DownloadRequest.size_bytes` so the pre-flight is a real capacity
  check, not just a reachability one.
- **HF_TOKEN rides the child env, not stdin** — spec #57 sketches "HF_TOKEN
  via stdin"; #81 hands it to the `hf` child via env (`HF_TOKEN`), the
  mechanism the CLI verifies (docs/research/engine-management-surfaces.md
  §6) and #63's pinned hand-off (`secrets.rs`,
  `token_rides_env_never_argv`). The token never rides argv, the
  envelope, or a response — tool output is redacted against it
  (`download::redact`). Trigger: the `hf` CLI grows a stdin token
  mechanism, or #82's audit shows token-adjacent leakage → revisit the
  delivery channel.
- **llama.cpp SSE framing is name-matched, not byte-verified** — the
  event names (`download_finished` / `download_failed`) are live-verified;
  the wire framing (data:/event: lines, multi-line payloads) is not, so
  `download::sse_verdict` matches the event name loosely per line.
  Trigger: the first live router download shows framing drift → pin the
  framing from a recorded stream.
- **Audit feed is capped at 50 rows on `/api/snapshot`** — #82 ships the
  data path: the additive `audit` feed carries the newest management
  events, newest first. The filterable events view (#96/#106) may want
  server-side filtering or deeper history than the feed holds. Trigger:
  the events view needs rows beyond the cap or filters the feed can't
  serve → add a dedicated additive route (query params included); the
  table already holds everything.
- **Audit writes are best-effort** — `audit::AuditedVerbs` logs and
  continues when the store write fails, so an audit gap never takes
  management down (the verb result still flows; ADR-0004 log carries the
  gap). Trigger: an audit gap becomes unacceptable (security/compliance
  review) → spool rows while the store is down or fail the invocation.
- **Provisioning version pin rides above the audited seam** —
  `HubDispatcher::pin_version` uses the raw session (a provisioning
  handshake, not a management verb), so pins write no audit row. Trigger:
  provisioning (#31) lands and needs a pin trail → route it through the
  audited seam or write explicit rows.
- **Timing-dependent tests flake under parallel load** —
  `shell::tests::probe_reports_owner_when_port_is_free` (ephemeral-port
  race; noted in the #57 contract), the verb_adapters process-timing
  tests (`vllm_swap_restarts_visibly_and_wake_retries`,
  `llama_router_mode_is_required_and_dynamic` — wake-retry counts and
  fake-engine process timing drift when the machine is loaded), and
  `download::tests::native_integrity_failures_refuse_honestly` (fake
  native-tool timing under load; surfaced during #94's gate runs), and
  `server::tests::fleet_table_lists_every_reported_node_with_latest_ticks`
  (ingest/fleet HTTP round-trips against `now_secs()` drift when the
  machine is loaded; surfaced during #101's gate runs). All pass in
  isolation; the verb_adapters pair surfaced during #82's gate runs and
  is untouched by #82.
  `bridge::tests::an_unanswered_question_is_reposted_with_a_recovered_note`
  surfaced during #104's gate runs: a loaded machine can fail the first
  spawn (ETXTBSY on the just-written script), putting a fresh-start
  note ahead of the re-post; #104 settled it by deriving the verdict
  from recorded call sequences instead of call order. Trigger: any of
  them flakes in CI → serialize them or derive the verdicts from
  recorded call sequences instead of wall-clock timing.
- **Hub ingest accepts unauthenticated batches until #91** — #83 ships
  the data path with the auth seam reserved: the Node pusher presents
  `Authorization: Bearer <token>` when `hub_token` is configured, and
  `server::route_ingest` merges without validating it (the tailnet is
  the current trust boundary; ADR-0005 sequences pairing separately).
  Trigger: #91 lands → validate the token and pin token ↔ Node name in
  `route_ingest` (the wire contract is already fixed by the pusher).
- **Failover gaps have edges #100 leaves open** — the bounded replay +
  Storage-box failover landed (#100): blips ride the next flush capped
  at `failover_buffer_ticks` per Engine; past `failover_after_s` the
  full backlog failover-pushes to the box; the Hub gap-pulls the window
  on revival. Three edges remain: (1) the gap-pull is one-shot at boot —
  a box unreachable then strands the gap until the next start; (2) a
  replacement Hub's fresh tokens are unknown to the box until its first
  snapshot sync, so a gap-pull right after replacement is refused; (3)
  the export gate is registry membership — any paired Node token can
  pull the whole gap (deliberate looseness on the tailnet trust
  boundary). Triggers: outages spanning restarts or box downtime →
  periodic retry; replacement-Hub gaps matter → sync the registry
  before pulling; the box faces untrusted tokens → per-Node export
  scoping.
- **Stamp shapes settled at #84, feel not yet exercised** — the
  structural-stamping split is wired: Bridge posts carry the reserved
  `◆ ` marker (`slack::post_bridge`), agent posts the bracketed repo
  prefix (`slack::stamp_agent`, applied in the MCP tool wrapper). The
  spec pins only the marker; the `[repo] ` prefix shape is this
  ticket's decision. Trigger: #46's feel pass or #105's routing wants
  a different agent-prefix shape → change `stamp_agent` in one place
  and re-capture the prototype.
- **MCP Slack tool placement decided at #84** — a subcommand of the
  monitor binary (`mcp-slack`), spawned by the harness per agent
  session; stdout _is_ the protocol, so the mode installs no logging
  subscriber (like `stub`/`dispatcher`). In-process was rejected:
  log-vs-protocol stdout collision plus lifecycle mismatch (the agent
  session's life ≠ the monitor's). Trigger: a harness that cannot
  spawn a stdio child, or an in-process tool request → revisit the
  seam (ADR-0009 rejected the Bridge as an extension; the tool side
  would need a new decision).
- **llama.cpp router scrape vs sleeping models (#86)** — `?autoload=false`
  on every router scrape stops the router from _spawning_ an unloaded
  model (build 12977's `is_autoload()` honours the param; a 400 answers
  and the collector skips), but upstream #23096's mechanism remains one
  layer deeper: a scrape of a _sleeping_ child still wakes it and resets
  its idle timer, because the wake rides the child's task queue past the
  router's autoload check. A monitored router with
  `--sleep-idle-seconds` therefore pins sleeping models resident.
  Trigger: sleep-idle VRAM reclaim matters on a monitored router, or
  upstream lands the GET exemption in `is_autoload()` → revisit the
  router poll plan (skip scrapes while the catalog says idle, or scrape
  children's own ephemeral-port `/metrics` discovered via
  `GET /models` → `status.args`).
- **llama.cpp router version while idle (#86)** — the router poll plan
  has no bare `/props` call, so the engine version is read only from
  per-loaded-model `/props?model=`; a router with zero loaded models
  reports no version and the `engine_version:` meta stays at its last
  known value. Trigger: churn detection needs the version from an idle
  router → add the bare `/props` (always answers, live-verified) to the
  router plan.
- **vLLM engine read token is construction-time (#87)** — the 0600
  store's Bearer token is read once when the collector is constructed;
  rotating it (ADR-0007 playbook: `put_engine_token` again) needs a
  monitor restart to take effect. vLLM's poll endpoints are
  auth-exempt even with `--api-key` (#50), so a stale token only
  breaks auth-covered surfaces the collector never polls. Trigger:
  token rotation on a live Node becomes routine → re-read per pass or
  add a reload path.
- **vLLM admission rejections unmapped (#87)** —
  `vllm:admission_rejections_total{reason=max_num_queued_reqs|max_num_queued_tokens}`
  (#50) has no 1:1 correspondence to Basalt's four refused columns
  (`kv_refused_admit/grow`, `queue_refused_full/timeout`), so the tick
  leaves them NULL rather than guessed. Trigger: a rule (#89) wants
  vLLM admission-rejection signal → map the reasons or add an additive
  column.
- **vLLM model name is null while idle (#87)** — the only poll surface
  carrying the model name is the `vllm:` families' `model_name` label
  (#50), and no sample exists until the first request; the status
  `model` stays null on an idle vLLM. Trigger: the dashboard needs the
  model name before the first request → probe `/v1/models`
  (auth-covered when `--api-key`) or accept a config-declared name.
- **SGLang info-surface fields inferred (#88)** — the model identity
  reads `model_path` from `/server_info` (the server-args dump; #51
  verified the endpoint and its key redaction, not the field name),
  and `/v1/loads`' `process_start_time` stays unmapped (unit/format
  unverified, so `uptime_s` is NULL rather than guessed). Trigger: a
  live SGLang node shows a null model, or uptime becomes a wanted
  signal → pin the fields against the running version (probe
  `/model_info` for identity).
- **SGLang per-stage queues are status-only (#88)** — the additive
  `stage_queues` status key (the `num_*_queue_reqs` gauges, #51) does
  not ride the frozen `/api/snapshot` `monitor` payload. Trigger: a
  dashboard or rule (#89) wants per-stage backpressure → surface the
  key additively.

- **Rule engine — landed (#89); multi-Engine TTFT attribution open** —
  `rules.rs` evaluates the 11 signals per Engine each tick and writes Alert
  episodes to the additive `alerts` table (the snapshot `ongoing`/`recent`
  feeds ride to #95/#96). The `ttft` rule takes p95 over harvested turns,
  but turns carry no Engine column (Basalt-only, ADR-0005), so on a
  multi-Engine Node the p95 mixes every Engine's turns. Trigger: a
  multi-Engine Node needs per-Engine TTFT SLOs → key turns by Engine
  (additive column) and filter the rule per Engine.
- **Event-rule "hold" is a quiet window, not a sustain gate (#89)** —
  point-event rules (preemptions, refusals, conv_evictions, saturation)
  open on the first breach and auto-resolve `hold_s` after the last one;
  only the sustained ladder rules (gpu_temp/vram/kv/cache_floor/ttft/
  tok_dip) and engine_down gate on a breach held continuously ≥ `hold_s`
  before opening (the AC hold gate). Trigger: an event rule needs a sustain
  gate → give `RuleSpec.event` rules a breach-since threshold.
- **GPU util is colouring-only, not a rule (#89)** — `util` rides
  `alerts.thresholds` from `UTIL_COLOR_STOPS` for tile/chart colour but is
  deliberately absent from the 11-rule registry (no `[alerts.util]`).
  Trigger: a util alert (sustained saturation / thermal-throttle proxy) is
  wanted → add it to `RULES` and drop the colouring-only special case.
- **Open Alerts do not escalate in place (#89)** — an opened Alert keeps
  its opening tier; a breach escalating WARNING → CRITICAL resolves the
  open Alert and opens a fresh one (sustained rules), so `duration_s`
  measures one tier's span. Trigger: a live episode must show its peak
  tier → update the open row's tier on escalation.
- **Prune estimate ignores alerts (#89)** — `prune` deletes Alert episodes
  by `opened_at` and reports `deleted_alerts`, but `prune_estimate` still
  counts Tick/Turn only, so the reclaimed-bytes estimate slightly
  understates once alerts accumulate. Trigger: alert rows grow numerous
  enough to matter → add an alert count to the estimate.
- **Event markers sit at bucket start, not event time (#90)** — the marker
  layer reads `/api/history`'s per-bucket events feed (#75), so a marker's
  x is the bucket start: up to one bucket (6 s at the default 1 h window)
  off the true event time, and same-bucket events share one marker by
  design (the aggregation the ticket asks for). Trigger: sub-bucket event
  timing wanted (short-window debugging) → the feed grows per-tick event
  timestamps (additive) and markers place from those.
- **Conversation markers ride the cache/KV subject charts (#90)** —
  park/unpark/evict markers map to the cache hit-ratio and KV/conversation
  charts, not the expert-lookups chart (tiered lookups are IO placement,
  not conversation lifecycle); restarts cover every Operational chart
  anyway. Trigger: operators want conversation events on the lookups
  chart too → add `"conversations"` to its `ann()` class list.
- **Pairing token entropy falls back off-Unix (#91)** — `hub::random_token`
  reads `/dev/urandom` on Unix; non-Unix platforms (and an unreadable
  urandom) fall back to a sha2 mix of clock + pid + counter + stack
  address — not a CSPRNG, and spec #57 has no rate limits on ingest, so
  an attacker who knew the mint instant could brute-force a token
  online. The Hub is a macOS/Linux laptop in every planned deployment,
  so this stays dormant. Trigger: the Hub actually runs on Windows (or a
  CSPRNG dependency becomes acceptable under the named-dependencies
  boundary) → declare `getrandom` and use it in `random_token`.
- **No revocation surface for minted tokens (#91)** — the registry has
  mint + pin but no revoke: rotating a Node's token means minting a
  fresh one and re-pasting it, while the old token stays valid (pinned
  to the same Node name). ADR-0007's loss playbook covers the Node keys
  and the PAT, not ingest tokens. Trigger: a token leaks or a Node
  leaves the fleet → add a revoke path (delete the registry record; the
  Node re-pairs with a fresh mint).
- **Basic credential has no rotation surface (#92)** — the dashboard
  Basic credential generates on the first exposed bind and lives at
  `secrets/hub/basic_auth` (0600); rotation is manual (delete the file,
  restart regenerates) and there is no revoke path — same shape as the
  minted-token note above. Trigger: a credential leaks → add a rotate
  command (or a revoke that forces regeneration on the next bind).
- **Local webview prompts on exposed binds (#92)** — the Basic regime
  follows the bind host, not the client: on a tailnet/LAN/wildcard bind
  even the desktop window's own fetch hits the 401 challenge once per
  session (the webview persists the credential; for wildcard binds
  `shell::window_url` maps the window to 127.0.0.1, which the wildcard
  bind still gates). Trigger: prompt friction on a docked Hub bound to
  the LAN → weigh exempting loopback-remote UI clients (weakens the
  bind-mode regime) over embedding the credential in the window URL
  (leaks via process listing — rejected).
- **Basic credential sits in the hub/ role dir (#92)** — ADR-0007 scopes
  stores per role, but the UI credential protects any instance's
  dashboard, so it lives under `hub/` beside the pairing registry (which
  any minting instance also writes). Trigger: role scoping hardens (e.g.
  box-only deployments) → move it to a machine-level dir under
  `secrets/`.
- **Rotation reaps user-placed files matching the snapshot pattern
  (#93)** — the receive dir is a backup drop zone: anything named
  `snapshot-<digits>.db` in it counts toward `keep` and rotation can
  reap it; only Hub-pushed snapshots are meant to live there. Trigger:
  a user stashes their own `snapshot-*.db` in the receive dir →
  namespace user files (e.g. exempt a `manual/` subdir) or refuse
  rotation when non-push files are present.
- **Quantile wave 2 + the +Inf-tail clamp (#94)** — the nine quantile
  columns populate from the #50/#51-exact latency histograms
  (Prometheus interpolation, cumulative-since-start, #75's reset
  guard); a quantile landing in the `+Inf` bucket clamps to the widest
  finite boundary because SQLite REAL cannot carry infinity (Prometheus
  returns +Inf there) — marked as a `shortcut:` in `histogram_quantile`.
  Phase families (queue/prefill/decode/inference/render) and true
  windowed quantiles are deferred. Trigger 1: a p90/p99 estimate
  actually clamps to the widest finite boundary on a live engine →
  revisit (store the clamp as NULL or add a tail flag column). Trigger
  2: histogram wave 2 lands (phase families populated) → drop the
  deferral note in `build_vllm_tick`/`build_sglang_tick` docs.
- **Churn-guard required lists drift with engine versions (#94)** — the
  required/optional marks (`collector.rs` consts +
  `docs/research/engine-metric-surfaces.md` §churn-guard family marks)
  pin the #49/#50/#51 explorations' family sets; an engine upgrade that
  renames or drops a required family makes the guard warn three ticks
  after every tick. Trigger: a churn warn fires after an engine upgrade
  with the family genuinely renamed/removed → update the required list
  and the marks doc together.
- **Alert delivery residuals (#95)** — four deferred edges of the delivery
  layer: (1) maintenance-mode auto-expiry — the spec marks it optional;
  the toggle is manual and in-process (a restart clears it). Trigger: a
  user leaves maintenance on and misses alerts → add a config expiry
  (hours) or a tray countdown. (2) The toggle is per-process: an
  attach-mode instance has no poller, so its tray hides the toggle and
  the owner's flag is unreachable from it. Trigger: a user runs attach
  expecting remote suppression → relay the toggle to the owner instance.
  (3) Quiet-hours local time reads `/etc/localtime` (TZif — Linux,
  macOS); Windows and minimal containers carry no zone file and fall
  back to UTC. Trigger: a Windows target matters, or a user reports
  quiet hours off by their UTC offset → add an offset source (registry
  TZ, `TZ` env). (4) Tray OS notifications ride `tauri-plugin-notification`
  untested headless (CI has no display); platform permission prompts
  (macOS, Windows toasts) are unverified. Trigger: a user reports
  missing tray notifications → check plugin permissions per platform.
- **Alerts strip / events-history edges (#96)** — two deferred edges of
  the ADR-0006 frontend: (1) the strip's "+N more" is plain text — past
  three ongoing episodes the overflow has no jump target into the Events
  row. Trigger: users report they cannot reach the overflow from the
  strip → make it a button that scrolls to `#row-events`. (2) The events
  section reads the snapshot `alerts.recent` feed, capped at 50 episodes;
  older rows stay in the alerts table until Prune but are unreachable
  from the dashboard. Trigger: users need episodes older than 50 → add a
  limit param to the feed or a dedicated endpoint (rides #106's
  drill-down seam).
- **Public status page deferred (spec #57 Family 4, #97)** — the
  Uptime-Kuma-style public status page stays out of this wave: it is only
  meaningful once LAN/Hub exposure lands (it rides the Hub transport
  decision). Trigger: Hub exposure ships and a shareable status view is
  wanted → build it on the Hub transport.
- **Turns surfaces interpolate engine strings raw (#97 note)** — #97
  escapes the beat tooltip (`esc()`), but the turns table (id / path /
  state / error, #69) and the more-info dialog (#69) still interpolate
  Basalt-supplied strings into innerHTML unescaped; a string carrying
  markup or a quote could break the row or inject (local-only trust
  boundary today). Trigger: a hardening pass or a markup-bearing engine
  string shows up → route the remaining interpolations through `esc()`.
- **Usage ledger feed gaps (#98)** — the ledger rides Basalt's request
  ring, Ollama's `/api/ps`, and llama.cpp's loaded models (both modes).
  vLLM/SGLang do not feed it: single-model engines with no per-model
  recency signal (vLLM's `model_name` label sticks after first serve,
  SGLang's `model_path` is static config — either way "always fresh"
  makes LRU ordering meaningless). The ledger is Node-local; Hub-side
  rows for the box-full prompt (#106) are not wired (the audit rows'
  precedent: ride the Hub snapshot/ingest). Triggers: (1) the fleet UI
  (#99) needs a last-used column on vLLM/SGLang model rows, or #102's
  archive ordering needs them → feed from engine sleep/state rather
  than label presence. (2) #102/#106 lands and the Hub UI needs
  cross-Node recency → add a ledger ride to the Hub data path.
- **Fleet CPU/disk columns await a Node-side hardware collector (#99)** —
  the fleet table ships the spec's CPU and disk columns reading "–":
  the tick schema carries no CPU/disk gauges, and spec #57 files hardware
  tick columns under "Not Engine asks" (DCGM/nvidia-smi or NULL —
  Node-side), with no ticket in this wave collecting them. The baseline
  tier today rides the Tick's GPU/RAM/VRAM/temp/power columns. Trigger:
  a Node-side hardware-collection ticket lands → additive tick columns
  (ADR-0002 machinery + the parity whitelist) and the fleet cells fill.
- **Fleet harness tier is inert until #108 (#99)** — the reporting tier
  "harness stats only from Nodes running an agent harness" has no data
  path yet: agent events and `surface=agent` audit rows ride the ingest
  seam in #108 (Agent fleet data path + Hub drill-down). Until it lands
  no Node reports harness data, and the fleet surface renders none —
  the gating is structural (no fabricated stats). Trigger: #108 merges →
  wire the harness stats from ingested agent rows (Node → repo →
  orchestrator → subagent).
- **Fleet membership rides activity-based presence (#99)** — "fleet
  membership follows presence" uses ADR-0005's in-app signals (window
  focused, loopback UI fetch within 60 s), so a docked-but-idle Hub
  drops out of its own fleet table until the next activity, and an away
  Hub's row is hidden even while it serves the UI over the tailnet.
  Trigger: users report the Hub row flickering → add dock detection
  (AC power / ethernet) or presence hysteresis.
- **No nav link from the frozen dashboard to the fleet surface (#99)** —
  ADR-0001 keeps the dashboard frozen, so `/fleet` is reached directly
  (bookmark / Hub shell) rather than from the dashboard's nav. Trigger:
  the freeze relaxes for navigation, or a Hub shell lands → link the
  fleet surface from it.
- **Archive deletes a model that may still be loaded (#102)** — the
  archive move deletes the Node's local copy after the box confirms the
  verified arrival, but nothing checks whether an Engine currently holds
  the model loaded (the #98 ledger records recency, not liveness). A
  loaded-then-archived model keeps serving from the Engine's memory until
  unload; the load composition pull-backs first, so recovery is automatic.
  Trigger: an Engine errors on a missing model file mid-session → add a
  loaded-set check to the archive loop's candidate filter (or refuse the
  `archive` verb for loaded models).
- **`bound_gb` compares used GB, not free GB (#102)** — the GB bound reads
  the used side of `df` (decimal GB: `used_bytes <= gb * 1e9`); a user
  reading "bound_gb = 500" as "archive when free drops below 500 GB" gets
  the inverse. Trigger: users report the loop firing at the wrong time →
  add a free-GB interpretation or a config warning naming the convention.
- **The automatic archive loop audits under no surface (#102)** — the
  loop's moves ride `tracing` + the notify seam; `Surface::Auto` stays
  reserved (audit rows are Hub-driven invocations), and the #98 note above
  already files the Hub-side ledger view. Trigger: the Hub UI needs an
  archive-history view → give the loop an audit ride (`Surface::Auto`) or
  a Hub-side ledger ingest.
- **Pull-back rides the box credential's `send` op (#102)** — spec #57
  says both directions ride one credential, so the endpoint's op allowlist
  includes `send` (the box streams an archived model back). A stricter
  reading (send = a separate credential) would split the key pair.
  Trigger: the spec clarifies send must be separately credentialed → mint
  a second pair or gate `send` behind an envelope flag.
- **Box-key provisioning UI is #106 (#102)** — `provision_box_key` (Hub
  side) mints and pushes the pair at box designation; no UI calls it yet,
  and the box-full prompt's row deletion awaits the `box-cleanup-delete`
  verb's UI seam. Trigger: #106 lands → wire the designation flow to the
  provisioning seam + the box-full prompt to `box-cleanup-delete`.
- **Late unpinned reactors are pin-checked but not reject-audited
  (#104)** — the inbound batch audits every unpinned reactor on first
  sighting; the `reactions.get` tick path pin-filters silently because
  it re-reports current state every round (an audit row would duplicate
  the batch path's). #104 routes reactors through the pin on both paths
  (#103's rule stays upstream). Trigger: reaction-driven actions gain
  per-reactor side effects → dedupe first sightings and audit them.
- **Audit dedup collapses on six columns (#103)** — the Hub-side merge
  keys on (ts, surface, verb, node, target, result); two distinct events
  in the same millisecond with identical metadata collapse to one row.
  Trigger: a user reports a missing reject/lifecycle row → add a
  per-row id or widen the key.
- **Half-pin leaves the team dimension open (#103)** — a `slack_user_id`
  pin without `slack_team_id` accepts the user from any team (config
  warns). Trigger: multi-team deployments appear → require both halves
  or document the open-team semantics in the UI.
- **Stale-blocked marks await the fleet data path (#108)** —
  `Interaction::stale_blocked` exposes the marks and the audit row
  rides the ingest seam; displaying them in the fleet table needs
  #108's data path. Trigger: #108 lands → surface the marks.
- **Crash-re-posted questions are not re-registered (#104)** — the
  Bridge clears the interaction layer on crash recovery: omp drops
  pending questions on resume, so the re-post is informational and
  nothing may answer it. Trigger: evidence omp resumes a live pending
  question → re-register it at re-post time.
- **Form parsing is minimal (#104)** — `parse_form` regex-reads the
  legend, radio values, and the first input's name; checkboxes,
  selects, nested or multi-question forms parse to no options (free
  text still answers the first input name). Trigger: omp emits richer
  forms → extend the parser or adopt a real HTML parser.
- **Reaction vocabulary is hardcoded emoji names (#104)** —
  `REACT_APPROVE`/`REACT_DENY`/`REACT_DEFER` pin Slack's default emoji
  names; custom emoji or renames would silently stop routing. Trigger:
  the vocabulary changes → update the constants (single source).
- **One live question per repo (#104)** — the interaction map keys
  repos to one pending question; a second question for the same repo
  replaces the first (the harness blocks a turn on one at a time).
  Trigger: concurrent per-repo questions appear → key by frame id.
- **Hooks spool shape is not pinned (#105)** — the observe-only
  watcher reads pending `extension_ui_request` lines (inform-only
  methods excluded) and `blocked: true` lines, keying episodes by
  repo/session + frame id; omp's hooks output shape was never probed.
  Trigger: capture omp's hooks spool → pin the shape (or adopt the
  real frame schema).
- **On-demand digest during suppression stays silent (#105)** — a
  `digest` request under quiet hours/maintenance rides the same gate
  as every delivery; queued items wait for the window lift. Trigger:
  a user wants an explicit request to override quiet → let the
  on-demand path bypass the gate.
- **The #logs raw dump posts every pipe frame (#105)** — ungated
  per-frame `chat.postMessage` to the muted sink; a busy repo could
  hit Slack rate limits (a 429 drops the dump, logged). Trigger:
  429s on #logs → batch the dump or gate it by config.
- **Suppressed soft pings are recorded, not held (#105)** — a
  suppressed `#alerts` ping rides an audit row (`alert`/`suppressed`)
  and drops; digest items instead stay queued and deliver after the
  window lifts. Trigger: a user wants suppressed pings held for
  later → hold them like the digest queue.
- **Agent-origin spin-up has no producer yet (#107)** — the fleet manager
  gates an agent-origin `#fleet` spin-up behind a ✅ proposal and tests it
  at the route seam, but nothing posts it in production: the home
  orchestrator has no `#fleet`-posting MCP tool, and
  `SlackTransport::check_inbound` drops non-◆ bot posts to `#fleet` (only
  pinned-user posts and reaction-carrying posts route). Trigger: add a
  `post_fleet` tool (#84) and route `#fleet` control-bus bot posts (except
  `◆ `-stamped ones) → end-to-end agent spin-ups.
- **Spin-up model/engine are recorded, not forwarded (#107)** — the fleet
  manager parses model/engine from `#fleet` commands (repo-declaration
  defaults fill unnamed ones) and names them in the proposal, but
  `Bridge::spawn_child` passes no model/engine flag to omp (the exact flags
  are unprobed), so a spun-up session runs the harness default rather than
  the named model. Trigger: probe omp's model/engine CLI flags → forward
  them in `spawn_child` (`RepoDecl` already carries both).
- **Top-level repo-channel posts are goals, not answers (#107)** — the
  fleet manager consumes a top-level user post in `#repo-*` as a goal
  (doorbell/steer the session); answers and defers now arrive only as
  thread replies and reactions (#104's surface). A user who types an
  answer or `defer` at top level has it treated as a new goal. Trigger:
  users answer at top level → disambiguate (e.g. treat top-level text as
  an answer while a question is pending, or require a goal prefix).
- **Doorbell prompt frame is not probe-captured (#107)** — the idle
  doorbell sends `{"type":"prompt","message":…}`, mirroring the probed
  `steer` shape; the RPC command table verifies the `prompt` verb but not
  its exact fields (shortcut comment in `bridge.rs`). Trigger: capture
  omp's RPC prompt verb → pin against `rpc-wire.schema.json`.
- **Management targets await the provisioning registry (#106/#31)** —
  the management plane resolves SSH targets only through the designated
  box and the explicit test seam; every other Node refuses honestly
  (`NoTarget`) because hub-assisted provisioning (#31) has not landed.
  Trigger: #31 lands → wire the per-Node target registry into
  `ManageApi` (the seam is `with_seams`' `targets`).
- **Engine uptime and per-Model state are honest gaps (#106)** — the
  drill-down renders `up –` and an `unknown` Model chip: the dispatcher's
  list/state verbs report neither per-engine uptime nor per-Model load
  state. Trigger: the verbs expose them → fill the drill-down rows.
- **Box cleanup list awaits a box listing (#106)** — box-cleanup-delete
  is allowlisted, box-gated and audited, but the box-full prompt
  (archived Models LRU-first + snapshots beyond keep-last-N) has no
  listing data path; the box Node view carries a banner instead.
  Trigger: the box exposes archive/snapshot listings → build the
  cleanup prompt on the box Node view.
- **Per-Model params are read-only (#106)** — the params modal shows
  the Model's params through the engine config (the config file layer
  is the source of truth; params apply on load). Trigger: a per-Model
  params store or verb lands → make the modal editable.
- **Subagent events carry the name only (#108)** — the fleet data
  path stamps one `surface=agent` row per `subagent_lifecycle` frame
  with the frame's `name` as `detail`; `status`/`phase` stay chat-side
  (the #logs dump and the digest), because the frame shape is not
  pinned beyond #52's probe. Trigger: the rpc-wire subagent schema is
  pinned (the `rpc-wire.schema.json` path #107 left open) → carry the
  phase into `detail` so the drill-down can show subagent state.
- **The Hub's stale-blocked mark names the repo, not the question
  (#108)** — #104's `StaleBlocked.question` (the question's first
  line) stays Node-local: audit rows are metadata-only, so the Hub
  fleet panel marks `stale-blocked ×N · <ago>` per repo instead.
  Trigger: a user wants question context on the Hub → decide a
  metadata-safe summary (e.g. a method label) and extend the row.
- **Agent-panel staleness keys off Node online (#108)** — the panel
  marks stale while the Node is not reporting, because agent rows and
  ticks ride the same flush (one watermark, one batch): fresh ticks
  imply fresh agent data. Trigger: agent events ever get their own
  cadence or transport → give the panel its own staleness signal.
