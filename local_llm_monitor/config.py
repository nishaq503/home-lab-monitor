"""Runtime configuration: CLI flags with sane defaults."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DB = PROJECT_ROOT / "data" / "monitor.db"


@dataclass(frozen=True)
class Config:
    basalt_url: str = "http://127.0.0.1:8080"
    host: str = "127.0.0.1"
    port: int = 8090
    tick_s: float = 1.0
    db_path: Path = DEFAULT_DB
    http_timeout_s: float = 3.0


def parse_args(argv: list[str] | None = None) -> Config:
    p = argparse.ArgumentParser(
        prog="local-llm-monitor",
        description="Poll a local Basalt server and serve a performance dashboard.",
    )
    p.add_argument("--basalt-url", default="http://127.0.0.1:8080",
                   help="base URL of the Basalt server (default: %(default)s)")
    p.add_argument("--host", default="127.0.0.1",
                   help="interface to bind the dashboard on (default: %(default)s; keep it local)")
    p.add_argument("--port", type=int, default=8090, help="dashboard port (default: %(default)s)")
    p.add_argument("--tick", type=float, default=1.0,
                   help="seconds between Basalt polls (default: %(default)s)")
    p.add_argument("--db", default=None,
                   help=f"SQLite path (default: {DEFAULT_DB})")
    a = p.parse_args(argv)
    db = Path(a.db).expanduser() if a.db else DEFAULT_DB
    return Config(
        basalt_url=a.basalt_url.rstrip("/"),
        host=a.host,
        port=a.port,
        tick_s=max(0.2, a.tick),
        db_path=db,
    )
