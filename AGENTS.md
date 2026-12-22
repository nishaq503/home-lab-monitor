## Agent skills

### Issue tracker

Issues live in GitHub Issues for nishaq503/home-lab-monitor, operated with the gh CLI. See `docs/agents/issue-tracker.md`.

### Triage labels

The five canonical triage roles, label strings equal to their names. See `docs/agents/triage-labels.md`.

### Domain docs

Single-context layout: GLOSSARY.md and docs/adr/ at the repo root. See `docs/agents/domain.md`.

### Git workflow

Clean linear history across all branches: features build on `integration/<issue>` branches cut from `main`; tickets branch off those, then rebase + squash-merge back. Always run `prek run --all-files` before every commit. See `docs/agents/git-workflow.md`.

## Definition of Done

Nothing merges to `main` or ships as a release tag on a commit with failing checks. CI (`.github/workflows/ci.yml`) runs the same gates on every push to `main`; a red run on a commit we release from is never acceptable — fix forward before tagging.

### Static gates

Run locally before merging; they mirror the CI job exactly:

1. `prek run --all-files` — cargo fmt, cargo clippy, cargo test (full Rust suite incl. the parity harness), Biome format/lint, Prettier, shellcheck, shfmt. The format hooks rewrite files in place: re-run until clean, then commit the formatted output.
2. `python3 -m unittest discover -s tests -t .` — harness self-tests. The cargo-test hook builds the debug binary they drive, so run the hooks first.

### Before cutting a release

3. The tagged commit passed the gates above and its `main` CI run is green (`gh run list --branch main`, `gh run watch <id>`).
4. The tag matches the single-sourced Cargo version (`src-tauri/Cargo.toml`) — bump the version first; the release workflow enforces it.
5. Watch the release run to completion; if red, fix forward (bump, re-tag), never leave it red.
6. The manual per-release footprint/residency run (`docs/release-checklist.md`) is separate scope from these static gates.
