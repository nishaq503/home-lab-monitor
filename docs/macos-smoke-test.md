# macOS smoke test — home-lab-monitor

One-time verification of the macOS half of issue #22 on a real Apple
Silicon machine: the dmg installs through the normal macOS flow, the
unsigned first-launch UX works as documented (Gatekeeper), and the app
launches through the first-run wizard to a live dashboard. The steps
apply to any release — swap `0.1.0` for the version under test.

Out of scope: residency behavior (close≠quit, single-instance handoff,
start-at-login registration) — that is issue #23's per-release manual
checklist, not this smoke test.

This doc is self-contained: the Mac, a browser, and optionally Terminal.
No dev tooling required.

## What you need

- An Apple Silicon Mac — the dmg is arm64-only; Intel builds are out of
  scope per issue #13.
- macOS 15 or newer for the documented first-launch flow; on older macOS,
  right-click → **Open** replaces System Settings → **Open Anyway**.
- Internet: the release download. No WebView2 concern — macOS uses the
  system WKWebView.
- A Basalt URL on another machine — Basalt does not run on macOS, so
  `localhost` will not work: this laptop booted into Arch with Basalt up,
  or another lab machine. Use its LAN address, `http://<host>:8080`.
  Nothing reachable? See "If Basalt is unreachable" — most steps still
  work.
- Release page:
  https://github.com/nishaq503/home-lab-monitor/releases/tag/v0.1.0

## Steps

### 1. Download

Grab `home-lab-monitor_0.1.0_aarch64.dmg` (and `SHA256SUMS.txt`). The
browser may flag the download — expected for an unsigned build; keep it.

Optional integrity check (Terminal, in your download folder):

```sh
shasum -a 256 home-lab-monitor_0.1.0_aarch64.dmg
```

Compare against the `SHA256SUMS.txt` line for that file (case-insensitive).

### 2. Install

Open the dmg and drag **home-lab-monitor** to the Applications alias —
the standard macOS install flow. If macOS blocks the dmg itself on open,
the same Open Anyway path from step 3 applies; the block you will
definitely see is the app's first launch.

### 3. First launch → Gatekeeper → wizard

- Double-click the app in Applications. Expect: a Gatekeeper dialog — the
  app cannot be opened because it is unsigned. This is the documented
  unsigned UX (AC 3), not a broken download.
- macOS 15+: **System Settings → Privacy & Security**, scroll to the
  security message, click **Open Anyway**, confirm. (Older macOS:
  right-click the app → **Open**.)
- Expect: the **first-run wizard** window. It appears exactly when
  `~/Library/Application Support/home-lab-monitor/config.toml` does not
  exist.
- Three questions:
  - **Engines** — keep `basalt` selected and enter the LAN address from
    the prerequisites; **Add engine** walks a multi-Engine setup.
  - **Node name** — defaults to this machine's hostname; keep it unless
    testing renaming.
  - **Start at login** — leave unchecked (opt-in; not under test here).
- Click **Test** on the engine row → expect "Connected." when Basalt is
  reachable. A failure here is not fatal: **Finish** and **Skip** both
  work regardless (the test is informational).

### 4. Finish → dashboard

- Expect: the wizard closes, the monitor backend starts, and the
  dashboard opens at `http://127.0.0.1:8090`.
- Expect: ticks accumulating — charts move once per second while Basalt
  answers.
- Expect: a menu bar icon (top right) showing the Node name and Basalt
  liveness.

### 5. Files on disk

Terminal — macOS keeps config and data in the same tree:

```sh
ls "$HOME/Library/Application Support/home-lab-monitor"
# expect: config.toml  monitor.db  (plus -wal/-shm files while running)
```

### 6. Quit and relaunch

- Quit from the menu bar icon's menu, relaunch from Applications or
  Launchpad.
- Expect: **no wizard** (config.toml now exists), the dashboard opens
  directly, ticks resume. This verifies the normal launch path; the
  first-run gate is the config file alone.

### 7. Optional — Basalt down

Stop Basalt: the dashboard keeps serving and ticks stop (gaps visible, no
fake zeros). Restart Basalt: ticks resume without intervention. One
glance is enough; this is core polling behavior, not residency plumbing.

## If something goes wrong

| Symptom                                       | Check / recovery                                                                                                                       |
| --------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| No "Open Anyway" button in Privacy & Security | It appears only after a blocked launch attempt — open the app once, then revisit the pane                                              |
| Dialog says the app "is damaged"              | Verify the SHA256 (step 1); if the hash matches, record it as a Gatekeeper variant — do not move to Trash                              |
| Test connection fails, Basalt is up           | `curl http://<basalt-url>/v1/status` from Terminal; confirm Basalt listens on the LAN, not loopback-only                               |
| App exits immediately / no dashboard          | Port 8090 busy? `lsof -i :8090`. Recovery: set `port = 8091` in `~/Library/Application Support/home-lab-monitor/config.toml`, relaunch |
| Wizard skipped on first launch                | config.toml already present from an earlier run — delete it and relaunch (monitor.db is untouched)                                     |

## If Basalt is unreachable

Finish (or Skip) the wizard anyway: the app starts, the dashboard renders
empty, and ticks stay stopped — designed behavior (history gaps visible,
never fake zeros). Install, Gatekeeper, wizard, menu bar, and file-layout
steps still verify; mark the Basalt-dependent observations (step 4 ticks,
step 7) as unverified in your notes.

## Recording results

Per step: pass/fail plus anything surprising. Carry the notes back to the
Arch session, or paste them into issue #22 from the browser — the issue
stays open until these smoke tests pass.

## Uninstall (after testing)

Drag `/Applications/home-lab-monitor.app` to the Trash. Config and data
survive in `~/Library/Application Support/home-lab-monitor/`; delete that
folder by hand for a clean slate.
