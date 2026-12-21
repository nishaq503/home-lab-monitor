# Logging stack: tracing + tracing-subscriber, stdout, RUST_LOG

The Rust core shipped with zero logging — the rust-magic-linter preset denies `println!`/`eprintln!`, and the config loader returns `Resolution::warnings` for the entry point to log (map user story #31; ADR-0003's "logged warning") — while the **Hub** north star (ADR-0002) demands per-**Node** context from one process aggregating N **Nodes**. Decided in the 2026-12-20 dependency review (grilling session; trail on #13): **tracing + tracing-subscriber, fmt layer to stdout, levels from `RUST_LOG` (env-filter feature), default `info`.** `init_logging()` in `src-tauri/src/lib.rs` installs the subscriber; the entry point (#17) calls it once at startup and wires the first call sites — startup config warnings, per-pass harvest errors.

- **Facade**: tracing's own, not `log`'s — but `tracing-log` is a default tracing-subscriber feature, so `log`-facade records (tauri core pulls `log` non-optionally at #18; the official tauri-plugin-log is log-based) flow into the same subscriber with no extra wiring.
- **Destination**: stdout only for v1 — the systemd/journald unit captures it (docs/future-work.md), matching the Python era's stdout prints. A rolling file or Webview console are additive later decisions; a log-file config key would change ADR-0003's settled schema.
- **Levels**: `RUST_LOG` through EnvFilter; an unparseable `RUST_LOG` degrades to `info` — the subscriber cannot warn about its own filter, and the degradation is documented on `init_logging`.
- **Structure**: multi-Node context rides on tracing fields and spans (`node = ...`, per-pull-cycle spans), never interpolated strings — string-only logs become grep soup at Hub scale.
- **Preset fit**: the clippy preset denies `unwrap`/`expect`/`panic`, so `init_logging` uses `try_init` (returns `Result`) rather than the panicking `init`, and error handling stays with the caller.

## Considered Options

- **log + fern** — rejected: the smaller stack, and Tauri already pulls the `log` facade, but no structured fields or spans — the Hub's per-Node logs degrade to interpolated strings; fern also has no `RUST_LOG` convention by default.
- **log + env_logger** — rejected: minimum surface and `RUST_LOG` for free, same string-only limitation; the structured Hub-era case is exactly what tracing buys.
- **ftlog** — rejected: "high-performance async" logging is irrelevant at a 1 Hz harvest rate; niche crate (195 stars, ~71K total downloads, v0.2.x) against cargo-deny's `unmaintained = warn` posture.
- **tauri-plugin-log as the core stack** — rejected: Tauri-only, and the headless binary (#17) must not depend on the shell; its log-facade records are captured anyway through the tracing-log bridge.

## Consequences

- `init_logging()` lands with **no caller** until #17's entry exists — deliberate: the stack and subscriber wiring precede the first log statements (startup warnings, per-pass harvest errors).
- Tauri's `log` records (#18) share the stdout stream via the default bridge; attaching a Webview console later is an additive layer decision, not a migration.
- Events carry structured fields (`node`, and later pull-cycle span context) rather than formatted strings — the convention Hub-era code inherits.
