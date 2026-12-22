# Changelog

What's new in each version of home-lab-monitor, newest first.

## Version 0.1.1 (December 22, 2026)

### A new look for the dashboard

- The dashboard is now one scrolling page, organized into labeled
  sections: Serving, Throughput, Queue & scheduling, Cache & KV,
  Memory tiers, Hardware, and Turns.
- Each section folds away when you're done with it — and your layout
  is remembered the next time you open the app.
- A sidebar jumps you to any section and wears a warning badge as soon
  as a number leaves its safe range.
- A banner at the top says at a glance whether everything is healthy
  or something needs your attention.
- Key numbers appear as tiles with mini-charts and color-coded
  thresholds.
- A new heartbeat strip shows your most recent requests, filterable by
  their state.

### Easier to install and run

- The app is now one self-contained program: no Python, no repository
  checkout — download an installer for Windows, macOS, or Linux and
  go.
- Clearer, step-by-step install instructions in the README.
- The app now keeps an eye on its own memory use, so it stays lean
  release after release.

## Version 0.1.0 (December 20, 2026)

- First release: home-lab-monitor for Linux, Windows, and macOS. A
  small tray app that watches your Basalt server — a live dashboard,
  history that survives restarts, and a glanceable health indicator in
  your tray.
