# Alerts: backend rule engine, dashboard freeze relaxed

ADR-0001/0003 froze the served vanilla-JS dashboard: settings are shell-owned, the frontend stays unchanged. The alerts & notifications subsystem (map ticket #33, resolved 2026-12-21) cannot live there — tray delivery, headless mode, event history, quiet hours, and the dead-man ping all need the backend poller loop. Decided: the Rust backend evaluates rules from TOML config each tick (per-rule stops + hold time), config is the single source of thresholds exposed via /api/snapshot, and the dashboard freeze is relaxed for the alerts UI — a persistent alerts strip under the banner plus an events-history section in the Diagnostic tier. The #32 precedent (new dashboard tiles and panels) had already bent the freeze; this ADR records the relaxation so future waves do not re-litigate it.

## Consequences

- Thresholds exist once (backend config), so frontend colouring and backend rules cannot drift; the frontend THRESH stops are superseded by snapshot-provided values, and one new CSS token carries the CRITICAL tier.
- Settings stay TOML + shell-owned UI per ADR-0003; alert rules add `[alerts.*]` config sections.
- engine-down (CRITICAL) is per-engine: a disabled metrics endpoint degrades with a hint, never as engine-down (ADR-0005).
