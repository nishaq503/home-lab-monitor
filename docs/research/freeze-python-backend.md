# Freezing the stdlib Python backend — feasibility + footprint (ticket #3)

**Question:** can the stdlib-only `local_llm_monitor` package (`requires-python >= 3.15`, zero runtime
deps; `sqlite3` + `urllib`/`http.server` + threads + `signal`) be frozen into a distributable desktop
executable, and does the frozen footprint fit the lean budget (≲200 MB RAM idle, installer ≲30 MB)?

**Verdict: YES — feasible today.** PyInstaller and Nuitka both support Python 3.15 and freeze this
package cleanly (measured end-to-end on Linux: builds, runs, serves, shuts down on SIGTERM). The
frozen backend is small and light: 13–39 MB bundle, ~35–47 MB idle RSS/PSS — the 200 MB budget has
plenty of headroom, and installer ≤30 MB is achievable on all three platforms. Two caveats:

1. **The frozen entry point must override the default DB path.** `config.py` derives `PROJECT_ROOT`
   from `Path(__file__)`, and PyInstaller freezes `__file__` to the _build-time source path_
   (measured, see below) — on a user machine that path does not exist and startup crashes. The
   desktop entry must pass an explicit `--db` in a per-OS user-data dir (packaging #8 / config #9).
2. **The WebView shell — not the backend — is what breaks the 200 MB budget on Linux.** A pywebview
   window (WebKitGTK) measured ~376–441 MB tree PSS on its own (ticket #5/#6 territory).

Also: **two of the four tools named in the ticket do not exist** — "brevo" and "before-builder"
are not real Python packaging tools (see §2). The real option set is PyInstaller + Nuitka.

All numbers below were measured 2026-12-20 on this repo's checkout unless marked _(est.)_.

---

## 1. Test environment

- Arch Linux, kernel 7.3.8, x86_64, 2 cores; system WebKitGTK 2.54.4 + GTK 3.24.
- Python 3.15.3, uv-managed **python-build-standalone** build (GIL-enabled; the same runtime `uv`
  installs — note it statically links OpenSSL 3.5.10 and builds `_ssl` into libpython).
- PyInstaller 6.22.3 (PyPI), Nuitka 4.4.4 (PyPI), pywebview + PyGObject (PyPI).
- App under test: the real package (837 LOC) + 32 KB of web assets, frozen from a worktree of `main`.

## 2. Tool support for Python 3.15 (as of 2026-12-20)

Python 3.15 was released **2026-10-09** ([What's new in 3.15](https://docs.python.org/3/whatsnew/3.15.html)).

| Tool                                | 3.15 status       | Notes                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| ----------------------------------- | ----------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **PyInstaller 6.22.3** (2026-09-12) | ✅ supported      | README: "Works out-of-the-box with any Python version 3.8-3.15"; CI "promote python 3.15 to stable version" landed 2026-10-16. **Windows-only bug:** `abi3.abi3t` (PEP 803) extensions + `python3t.dll` collection broken on non-free-threaded 3.15 ([#9562](https://github.com/pyinstaller/pyinstaller/issues/9562), opened 2026-10-29, closed 2026-10-31); the fix commit is on `develop` but **in no tagged release** as of 2026-12-20 → Windows+3.15 builds need PyInstaller from git until 6.23. Linux/macOS unaffected (abi3t is Windows-only). |
| **Nuitka 4.4** (2026-11-28) / 4.4.4 | ✅ official       | Release notes: "focus on Python 3.15 official support"; 4.3 (2026-10-12) had it experimental ([changelog](https://nuitka.net/changelog/Changelog.html)); download page: "Python 2.6 to 3.15". Requires a C compiler; Linux standalone/onefile additionally requires `patchelf` (0.18.0 is rejected as buggy — 0.19.3 works).                                                                                                                                                                                                                          |
| **brevo**                           | ❌ does not exist | No PyPI project, no GitHub repo (searched PyPI + GitHub API + web). All "brevo" hits are the Brevo email-marketing API client. Closest namesake: [brevi](https://github.com/ets-public/brevi) (Rust Python→native compiler for agent-written code, verified against CPython 3.13) — **archived**, development stopped ([postmortem](https://brevi-lang.org/)). Not a candidate.                                                                                                                                                                       |
| **before-builder**                  | ❌ does not exist | Zero GitHub repos by that name, nothing on PyPI. Closest real CI helpers: [Nuitka-Action](https://github.com/Nuitka/Nuitka-Action) (official matrix builds), [espressif/python-binary-action](https://github.com/espressif/python-binary-action) (PyInstaller multi-platform). Runtime provider for all of them: [python-build-standalone](https://github.com/astral-sh/python-build-standalone) (prebuilt CPython for all three platforms — what uv installs, and what was measured here).                                                           |

## 3. Measured bundle size (Linux x86_64)

| Build                   | Size                    | Composition                                                                                                                |
| ----------------------- | ----------------------- | -------------------------------------------------------------------------------------------------------------------------- |
| PyInstaller **onedir**  | **36 MB**               | libpython3.15.so 24 MB (static OpenSSL inside), stdlib ext modules 8.5 MB, base_library.zip 1.4 MB, app + web assets 32 KB |
| PyInstaller **onefile** | **13 MB** (single file) | extracts to `/tmp/_MEI*` at every start; temp dir cleaned on exit                                                          |
| Nuitka **standalone**   | **39 MB**               | libpython3.15.so 23 MB + compiled program 5.5 MB + compiled ext modules                                                    |
| Nuitka **onefile**      | **11 MB** (single file) | runtime = bootstrap parent + child process                                                                                 |

Build times (2 cores): PyInstaller onedir 3.4 s; Nuitka standalone ~20–40 s (Nuitka compiles only
the reachable modules — trivial for a stdlib-only app).

### Per-platform estimates _(est., grounded in measured components)_

- **Windows** — from the official embeddable package (python-3.15.3-embed-amd64.zip: 13.7 MB
  compressed / 26.6 MB extracted; `python315.dll` 7.8 MB, `libcrypto-3.dll` 6.1 MB,
  `python315.zip` stdlib 4.8 MB, `sqlite3.dll` 1.7 MB, `libssl-3.dll` 1.3 MB):
  PyInstaller onedir ≈ **23–28 MB**, onefile ≈ **10–13 MB**, installer (Inno Setup/NSIS) ≈ same. ✅ ≤30 MB.
- **macOS** — from the python-build-standalone darwin tarball (x86_64: `libpython3.15.dylib`
  13.8 MB, whole `python/lib` tree 14 MB, tarball 25 MB): onedir ≈ **20–28 MB per arch**;
  universal2 ≈ **35–50 MB** ✗ tight vs 30 MB; arm64-only ✅. (GitHub `macos-latest` is arm64;
  Intel Macs are a shrinking segment and Basalt doesn't run on macOS at all — the macOS monitor
  points at a remote Basalt.)
- **Linux** — measured above: ✅ on both modes.

## 4. Measured idle footprint (Linux; Basalt deliberately down = worst-case polling)

| Process                                | RSS                                               | PSS     |
| -------------------------------------- | ------------------------------------------------- | ------- |
| unfrozen `python -m local_llm_monitor` | 35.5 MB                                           | —       |
| PyInstaller onedir                     | 34.2 MB                                           | 46.6 MB |
| PyInstaller onefile                    | ~36.6 MB (2 MB bootstrap parent + ~34.5 MB child) | —       |
| Nuitka standalone                      | ~40.9 MB                                          | —       |
| Nuitka onefile                         | ~52.9 MB (12.3 MB parent + 40.6 MB child)         | —       |

Freezing overhead ≈ **0–6 MB RSS** over the unfrozen baseline. All modes: dashboard served
(HTTP 200), collector thread survived Basalt being down, **clean exit on SIGTERM, no orphans**,
onefile first-HTTP ≈0.3 s after launch. Backend idle footprint fits the 200 MB budget with ~4× headroom.

### The WebView window (pywebview + WebKitGTK 2.54.4, measured)

| Configuration                                                           | Tree PSS (app + WebKit processes)                                         |
| ----------------------------------------------------------------------- | ------------------------------------------------------------------------- |
| pywebview showing the dashboard (unfrozen)                              | **411 MB** (app 172 + WebKitWebProcess 208 + WebKitNetworkProcess 31)     |
| pywebview showing `about:blank`                                         | **376 MB** — page content adds only ~35 MB; the WebKit baseline dominates |
| pywebview frozen (PyInstaller onedir, 178 MB bundle incl. GTK/ICU data) | **441 MB**                                                                |

- `libwebkit2gtk` is **not** bundleable by PyInstaller here: the frozen app still loads the system
  WebKitGTK + GI typelibs at runtime → a frozen Linux app is **not self-contained** with pywebview.
- Backend + WebView combined ≈ **460–490 MB PSS** — roughly 2.3× the 200 MB budget. The shell
  framework decision (#5/#6) must avoid WebKitGTK on Linux (or accept the overrun); this is a
  WebKit-characteristic finding, not a freezing defect. (Windows Edge WebView2 / macOS WKWebView
  runtimes have different footprints — shell survey territory.)

## 5. Clean-freeze risk assessment, module by module

- **`sqlite3`** — clean. `_sqlite3` extension collected; store creates the DB parent dir
  (`store.py:210`); Windows ships `sqlite3.dll` (1.7 MB) which PyInstaller collects.
- **`ssl`** — low risk, mostly moot. `urllib.request` imports `ssl` inside `try/except`
  (`_have_ssl` flag, `urllib/request.py:109-114`); the app polls `http://` localhost only, so TLS is
  never exercised. In the PBS build `_ssl` is _built into libpython_ (nothing extra collected).
  On official Windows builds the top-level guarded import is still visible to module analysis →
  `_ssl.pyd` + `libssl-3.dll` + `libcrypto-3.dll` (~7.4 MB) get bundled even for HTTP-only;
  excludable via `--exclude-module` if the 30 MB budget ever tightens.
- **`http.server` / `http.client` / threads / `signal`** — no risk observed. `ThreadingHTTPServer`,
  the collector + server threads, and the SIGTERM handler all behaved identically frozen vs
  unfrozen; all four frozen builds shut down cleanly on SIGTERM. Windows caveat (not a freeze bug):
  there is no real SIGTERM on Windows (`TerminateProcess` skips cleanup) — the tray shutdown path
  must not rely on it (#5).
- **⚠ Default DB path breaks when frozen (measured).** `config.py` computes
  `PROJECT_ROOT = Path(__file__).resolve().parents[1]`. Probe build: with `sys._MEIPASS` =
  `dist/probe/_internal`, the frozen `local_llm_monitor.config.__file__` was the **build-time source
  path** (`/tmp/wf-.../local_llm_monitor/config.py`), so `PROJECT_ROOT` pointed at the source tree.
  On a user machine that path doesn't exist → `mkdir`/`connect` fails → **crash at startup**.
  The frozen entry must pass an explicit `--db` (per-OS user-data dir: `~/.local/share`,
  `%APPDATA%`, `~/Library/Application Support`). Feeds #8 (packaging) and #9 (config surface).
- **onefile self-extraction** — every start unpacks the full bundle to a temp dir (measured +0.3 s
  here; also draws AV heuristics and leaves extraction debris if killed hard). For a _resident_
  app, **onedir is the better default**; onefile only wins on download size.
- **Nuitka packaging gotchas** — the package must be discoverable at _compile_ time
  (`--include-package=local_llm_monitor` or run from the package root); a runtime `sys.path` hack in
  the entry script makes Nuitka compile nothing and fail at runtime with `ModuleNotFoundError`
  (hit and fixed during testing). PyInstaller handles the same layout via `--paths` without complaint.

## 6. CI build requirements

- **Native runner matrix required — one runner cannot produce all three targets.**
  PyInstaller: "it is not a cross-compiler: to make a Windows app you run PyInstaller in Windows"
  (README). Nuitka 4.4's cross-compilation targets are experimental WASI only — not Windows/macOS
  from Linux. Matrix: `ubuntu-latest`, `windows-latest`, `macos-latest` (arm64; Intel mac runners
  are retired/deprecated). Public repo → GitHub Actions minutes are free.
- Build time is a non-issue: seconds per target for this app (§3).
- Toolchain pins: Python 3.15.x (uv or `actions/setup-python`); C compiler for Nuitka (all three
  runners have one); `patchelf` ≥0.19 on the Linux Nuitka job; **Windows PyInstaller from git
  `develop` until the next tagged release** (abi3t fix, §2). [Nuitka-Action](https://github.com/Nuitka/Nuitka-Action)
  wraps the matrix if wanted.

## 7. Unsigned-distribution consequences

- **Windows** ([Microsoft Learn, updated 2026-11-10](https://learn.microsoft.com/en-us/windows/apps/package-and-deploy/code-signing-options)):
  unsigned → "**Strong SmartScreen block; enterprises may block entirely**" — lay users will hit
  the blue "Windows protected your PC" dialog and must click More info → Run anyway; some orgs
  block outright. Signing does **not** remove initial warnings: reputation builds over time with a
  consistent identity (EV's instant-bypass was removed in 2024). Options: Azure Artifact Signing
  ~$9.99/mo (CI-friendly, no HSM; **individuals limited to USA/Canada**), OV cert $150–300/yr,
  EV $400+/yr (no longer worth it for SmartScreen), or [SignPath Foundation](https://signpath.io)
  free OV signing for qualifying open-source projects.
- **macOS** ([Apple Developer News](https://developer.apple.com/news/?id=saqachfa),
  [Apple Support](https://support.apple.com/guide/mac-help/open-a-mac-app-from-an-unidentified-developer-mh40616/mac)):
  unsigned/un-notarized → Gatekeeper warning dialogs; **since macOS 15 Sequoia the Control-click
  override is gone** — users must go to System Settings → Privacy & Security → Open Anyway
  (plus the "Apple could not verify … is free of malware" dialog when un-notarized).
  Developer ID ($99/yr) + notarization is the only seamless path. Secondary concern: Basalt never
  runs on macOS, so the macOS monitor is a remote-Basalt niche.
- **Linux**: no OS-level gate; unsigned binaries run fine. Friction is desktop-integration level
  (manual `.desktop` trust, AppImage needing fuse2 on recent distros) — packaging ticket #8.

## 8. Recommendation for the spec

1. **Freeze with PyInstaller, onedir mode** (mature; 3.15 stable-release support on Linux/macOS
   today; Windows needs a git-build until 6.23). **Nuitka standalone** is the viable alternative —
   smaller onefile, official 3.15 support, but slower builds and the `patchelf`/`--include-package`
   quirks above. Either way the backend fits the budget with room to spare.
2. **Fix the DB path for frozen builds** (explicit `--db` in a per-OS user-data dir) — otherwise
   the frozen app cannot start (§5).
3. **Resolve the shell before budgeting RAM**: the backend is ~35–47 MB; a WebKitGTK-based window
   is ~380–440 MB on Linux and not self-contained (#5/#6). A headless/tray-only or non-WebKit
   shell keeps the whole app inside 200 MB.
4. **CI**: 3-runner native matrix, free for a public repo; seconds of build time per target.
5. **Unsigned v1 is workable but bumpy on Windows** (SmartScreen block until reputation builds) —
   budget ~$10/mo (Azure Artifact Signing, if US/CA individual) or SignPath Foundation for free
   signing; macOS needs the System-Settings dance documented in the release notes.

---

_Method: all Linux numbers measured on this machine 2026-12-20 (frozen builds of the real package
from a `main` worktree; RSS via `ps`, PSS via `/proc/<pid>/smaps_rollup`, summed over the process
tree; WebKit trees measured with the dashboard served by the frozen backend on a non-default port;
test DBs kept in /tmp — the repo's live `data/` was never touched). Windows/macOS bundle numbers
are estimates from measured component sizes (embeddable zip, PBS darwin tarball) and are labelled
*(est.)*. Sources: python.org whatsnew 3.15; pyinstaller/pyinstaller README + issues/commits
(#9562, dda9f64, CI promote commit); nuitka.net release 4.4 post, changelog, download page;
python-build-standalone releases; Microsoft Learn code-signing-options; Apple Developer News +
Apple Support Gatekeeper pages; brevi-lang.org postmortem._
