# Desktop stack: Tauri v2 shell, Rust core backend

The local-llm-monitor desktop app must be a resident tray app for Linux/macOS/Windows inside a lean budget (≲200 MB idle RAM, ≲30 MB installer), distributed unsigned via GitHub Releases, WebView-only. After surveying four shell frameworks and weighing two backend paths (map ticket #6, resolved 2026-12-20): **Tauri v2 with the monitor backend ported to Rust as the app core**. The existing stdlib Python backend retires behind a parity gate; the Rust core keeps serving the dashboard in-process on 127.0.0.1:8090.

## Considered Options

- **Frozen stdlib Python as a sidecar under Tauri** — rejected despite the zero rewrite: it keeps a two-process app (sidecar lifecycle, no SIGTERM on Windows), carries Python 3.15 freezing quirks (PyInstaller-from-git on Windows until 6.23; frozen `__file__` breaks the default DB path), and leaves Basalt contract drift landing on two implementations. The measured backend (idle RSS 34–41 MB) already fit the budget — the shell, not the backend, was the concern — but the Rust core also removes the two-process glue (probe RSS 7.4 MB).
- **Wails v3 + Go rewrite** — rejected: stable only since 2026-10-26 with no v3 footprint measurement ever; the only idle number on record is v2's 194.0 MB, at the budget ceiling; the WebKitGTK 6.0 default excludes Ubuntu 22.04/Debian 12 hosts (legacy tag slated for removal in v3.1). The Go port is cheaper (7.5–8.5 vs 9.5–11.5 person-days), but Tauri's health (113.5k★, dual MIT/Apache-2.0, official tray/single-instance/autostart plugins, documented GitHub pipelines) dominates maintenance risk.
- **pywebview / Neutralino** — rejected: no tray or single-instance API (DIY glue); Neutralino's single-instance request open ~4 years; neither has reliable footprint numbers.
- **Electron** — excluded by budget before survey: installer 4–12× over ≲30 MB.

## Consequences

- After the parity gate (stub-Basalt fixtures → diff tick rows, history buckets, API responses, schema dump), the Python package leaves the runtime path and the repo migrates to Rust tooling (cargo/clippy/rustfmt hooks join prek; uv/ruff/ty retire with it). Headless/CLI mode becomes a flag on the Rust binary; how it ships is decided in the packaging ticket (#8).
- The in-process server (a port of server.py: 6-route JSON API + static dashboard + traversal guard) keeps the vanilla-JS frontend unchanged, gives headless mode and the app UI one serving path, and preserves the port-8090 probe as the instance lock alongside Tauri's single-instance plugin.
- Linux idle may exceed ≲200 MB: the WebKitGTK web+network process baseline measured ≈240 MB tree PSS on Arch (ticket #3, via pywebview). A follow-up spike (#12) measures before the spec is assembled; if over budget, the spec records the measured number as the Linux ceiling. ≲200 MB stands for Windows (Tauri idle measured 141.6 MB private) and macOS (59.5 MiB).
- Basalt contract drift (v0.10, moving) now lands on one Rust implementation; the parity harness is the gate that makes the port safe. Verification protocol: per-release manual checklist across all three platforms + a nightly Linux CI job recording the RSS trend (tree PSS, 60 s idle, Basalt down/up, packaged artifact) — never a hard gate (runner noise).
