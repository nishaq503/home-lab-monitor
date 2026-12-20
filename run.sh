#!/usr/bin/env bash
# Start the monitor. uv creates .venv (Python 3.15) on first run, then the
# dashboard is served on http://127.0.0.1:8090 (override with --port).
set -euo pipefail
cd "$(dirname "$0")"
exec uv run python -m local_llm_monitor "$@"
