# Per-release checklist — home-lab-monitor

Run before every release. This is the manual verification CI cannot
host (spec #13, "Testing Decisions"): the footprint run across all
three platforms, the secondary latency/CPU checks, and the residency
protocol — CI runners cannot host the SNI tray environment. The Linux
RSS trend is automated separately: nightly
[`.github/workflows/footprint.yml`](../.github/workflows/footprint.yml)
records tree PSS to the `footprint-trend` branch (ticket #23); this
checklist is the per-release manual run on top of it.

Budget (spec #13): ≲200 MB idle / ~0% idle CPU / ≲30 MB installer.
Linux recorded ceiling: ≈402 MiB steady-state tree PSS — WebKitGTK
web+network dominates, so a Linux number near the ceiling is the
trend, not a failure (ADR-0001). Windows reference: 141.6 MB private
working set; macOS reference: 59.5 MiB footprint, all processes
(both Tauri v2 measurements from the shell-framework survey).

The steps apply to any release — swap the version everywhere below.

## 0. Setup

- Version under test: `v____` (release page artifacts + `SHA256SUMS.txt`).
- One machine per platform: Linux x64, Windows x64, macOS arm64.
- A Basalt reachable from each machine — for macOS that is necessarily
  a remote Basalt on the LAN (Basalt does not run on macOS).
- For the Linux run: a repo checkout (the sampler script lives there;
  it is stdlib-only Python, no dev tooling needed).
- Reference numbers: Actions → **Footprint trend** → the last runs
  (Linux, fresh-launch idle, Basalt up and down).

## 1. Footprint run — all three platforms

Protocol, every platform: install/launch the app normally (no dev
flags), let the dashboard go live with ticks flowing, then:

1. **Basalt up**: 60 s idle, then record the footprint numbers below.
2. **Basalt down**: stop Basalt (or repoint the app at a dead URL),
   wait ~5 s for the collector to notice the failure, 60 s idle,
   record again. Worst-case polling is the heavier state
   (docs/research/freeze-python-backend.md §4).

### Linux

From a repo checkout, with the app running:

```sh
python3 scripts/footprint.py sample --pid "$(pgrep -o -f home-lab-monitor)"
```

`pgrep -o` picks the oldest match (the app; `comm` is truncated, so
`pgrep -x` does not match). The JSON reports `tree_pss_kib` (smaps_rollup
Pss summed over the process tree — the primary number), `private_rss_kib`
(main-process private RSS — secondary), and the tree `pids`. CI-grade
rigor: take three samples a few seconds apart and use the median — the
nightly job does exactly this via `measure --wait 60 --samples 3`.

Record, per scenario: tree PSS, private RSS, process count. Compare
against the nightly trend and the previous release.

### Windows

Task Manager → **Details**, or PowerShell:

```powershell
(Get-Process home-lab-monitor).PrivateMemorySize64 / 1MB
Get-Process msedgewebview2 -ErrorAction SilentlyContinue |
  Measure-Object PrivateMemorySize64 -Sum | Select-Object -ExpandProperty Sum / 1MB
```

Record the main process's private working set and the WebView2 helper
total separately (the two together are the app's idle memory; state
which numbers you recorded). Compare against 141.6 MB and the previous
release.

### macOS

Activity Monitor → **Memory** tab: sum the **Memory** column
(phys_footprint) across `home-lab-monitor` and its WebKit helpers
(`com.apple.WebKit.WebProcess`, `.Networking`, `.GPU`). Record the sum
per scenario. Compare against 59.5 MiB and the previous release.

## 2. Secondary checks — all three platforms

- **Show-on-click latency**: close the dashboard window (it hides, the
  app lives — §3), then tray menu → **Show**: the window reappears.
  Target ≲1 s; record the actual feeling (fast / sluggish / broken).
- **Time-to-first-dashboard**: cold launch with config present (no
  wizard) → the dashboard window renders with ticks moving. Record
  seconds from launch.
- **Idle CPU**: right after the 60 s idle footprint run, the app plus
  helpers together should sit at ≲1% CPU (Task Manager / Activity
  Monitor / `top`). Record the number.

## 3. Residency protocol — what CI cannot host

- **close ≠ quit**: close the dashboard window → the process survives,
  ticks keep accumulating (dashboard still serves on reopen; tray
  liveness keeps updating).
- **Single-instance handoff**: launch a second copy → it focuses the
  existing window instead of starting a competing monitor (no second
  process holding the DB or the port).
- **Start at login**: tray checkbox on → registration exists
  (Linux `~/.config/autostart/home-lab-monitor.desktop`, Windows
  `HKCU\...\Run` + `StartupApproved`, macOS LaunchAgent plist); off →
  removed. Effective at next login — record the registration state,
  a logout/login round is optional.

## 4. Record results

Per platform: pass/fail plus the numbers (footprint up/down, show
latency, time-to-first-dashboard, idle CPU, residency). Paste the
table into a comment on the release issue; compare against the previous
release and the Linux nightly trend. A regression beyond run-to-run
noise gets its own issue, not a silent re-run.

## Related docs

- `docs/macos-smoke-test.md`, `docs/windows-smoke-test.md` — the
  one-time issue #22 install/first-launch verifications (different
  scope: they do not cover footprint, latency, or residency).
- `.github/workflows/footprint.yml` — the automated Linux nightly
  trend this checklist complements.
