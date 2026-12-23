# Windows smoke test — home-lab-monitor

One-time verification of the Windows half of issue #22 on a real x64
machine: the NSIS installer installs per-user without admin, the unsigned
first-launch UX works as documented, and the app launches through the
first-run wizard to a live dashboard. The steps apply to any release —
swap `0.1.0` for the version under test.

Out of scope: residency behavior (close≠quit, single-instance handoff,
start-at-login registration) — that is issue #23's per-release manual
checklist, not this smoke test.

This doc is self-contained: Windows, a browser, and optionally PowerShell.
No dev tooling required.

## What you need

- This laptop rebooted into its Windows side (x64).
- Internet: the release download, and the WebView2 runtime if the machine
  lacks it (Windows 11 ships it; the installer fetches it otherwise —
  Tauri's default `downloadBootstrapper` mode).
- A Basalt URL reachable from Windows:
  - Basalt on this machine: `http://127.0.0.1:8080`.
  - Basalt on another lab machine: its LAN address, `http://<host>:8080`.
  - Nothing reachable? See "If Basalt is unreachable" — most steps still
    work.
- Release page:
  https://github.com/nishaq503/home-lab-monitor/releases/tag/v0.1.0

## Steps

### 1. Download

Grab `home-lab-monitor_0.1.0_x64-setup.exe` (and `SHA256SUMS.txt`) from
the release page. The browser may flag the download — expected for an
unsigned build; keep it.

Optional integrity check (PowerShell):

```powershell
Get-FileHash .\home-lab-monitor_0.1.0_x64-setup.exe -Algorithm SHA256
```

Compare the hash against the `SHA256SUMS.txt` line for that file
(case-insensitive).

### 2. Run the installer

- Expect: SmartScreen "Windows protected your PC" — click **More info** →
  **Run anyway**. This is exactly the documented unsigned UX (AC 3).
- Expect: **no UAC or admin prompt** — the installer is per-user
  (`installMode: currentUser`, pinned in `tauri.conf.json`). A prompt here
  is a FAIL — record it.
- Install to the default location; the summary page shows the target
  directory (per-user mode lives under `%LOCALAPPDATA%\Programs\`).
- Expect: a Start-menu shortcut "home-lab-monitor".

### 3. First launch → wizard

- Expect: SmartScreen may appear again for the app itself — **Run anyway**.
- Expect: the **first-run wizard** window. It appears exactly when
  `%APPDATA%\home-lab-monitor\config.toml` does not exist.
- Three questions:
  - **Engines** — keep `basalt` selected and enter the reachable URL
    from the prerequisites; **Add engine** walks a multi-Engine setup.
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
- Expect: a tray icon showing the Node name and Basalt liveness.

### 5. Files on disk

PowerShell:

```powershell
Test-Path "$env:APPDATA\home-lab-monitor\config.toml"      # True — the wizard wrote it
Test-Path "$env:LOCALAPPDATA\home-lab-monitor\monitor.db"  # True — SQLite history
```

### 6. Quit and relaunch

- Quit from the tray menu, relaunch from the Start menu.
- Expect: **no wizard** (config.toml now exists), the dashboard opens
  directly, ticks resume. This verifies the normal launch path; the
  first-run gate is the config file alone.

### 7. Optional — Basalt down

Stop Basalt: the dashboard keeps serving and ticks stop (gaps visible, no
fake zeros). Restart Basalt: ticks resume without intervention. One
glance is enough; this is core polling behavior, not residency plumbing.

## If something goes wrong

| Symptom                              | Check / recovery                                                                                                                         |
| ------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------- |
| Installer demands admin/UAC          | FAIL — record; AC 1 requires per-user, no admin                                                                                          |
| SmartScreen won't dismiss            | **More info** → **Run anyway**; do not disable SmartScreen globally                                                                      |
| Test connection fails, Basalt is up  | From PowerShell: `Invoke-RestMethod http://<basalt-url>/v1/status`; record the URL used                                                  |
| App exits immediately / no dashboard | Port 8090 busy? `netstat -ano \| findstr :8090`. Recovery: set `port = 8091` in `%APPDATA%\home-lab-monitor\config.toml`, relaunch       |
| WebView2 error on launch             | Install the Evergreen WebView2 runtime (Microsoft); Win11 ships it                                                                       |
| Wizard skipped on first launch       | config.toml already present from an earlier run — delete `%APPDATA%\home-lab-monitor\config.toml` and relaunch (monitor.db is untouched) |

## If Basalt is unreachable

Finish (or Skip) the wizard anyway: the app starts, the dashboard renders
empty, and ticks stay stopped — designed behavior (history gaps visible,
never fake zeros). Install, SmartScreen, wizard, tray, and file-layout
steps still verify; mark the Basalt-dependent observations (step 4 ticks,
step 7) as unverified in your notes.

## Recording results

Per step: pass/fail plus anything surprising. Carry the notes back to the
Arch session, or paste them into issue #22 from the browser — the issue
stays open until these smoke tests pass.

## Uninstall (after testing)

Start menu → **Uninstall home-lab-monitor** (or the uninstaller in the
install directory). Config and data survive in `%APPDATA%` /
`%LOCALAPPDATA%`; delete those folders by hand for a clean slate.
