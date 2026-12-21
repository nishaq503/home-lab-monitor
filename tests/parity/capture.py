"""Capture runner: drives a monitor process against StubBasalt and records its observable outputs.

The monitor is a black box (the parity seam of spec #13): the runner only passes the
standard CLI flags, waits until the monitor has really polled Basalt, then records
what the running monitor exposes — the six JSON API routes, SQLite rows, and the
schema. Run-dependent artifacts (timestamps, file sizes, tick counts) stay raw here;
``diff.py`` normalizes them when comparing bundles.
"""

from __future__ import annotations

import hashlib
import json
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .stub_basalt import FIXTURES, StubBasalt

REPO_ROOT = Path(__file__).resolve().parents[2]
FIXTURE_FILES = ("metrics.prom", "status.json", "slots.json", "monitor.json")


class CaptureError(RuntimeError):
    """The monitor could not be driven, or died mid-capture."""


@dataclass(frozen=True)
class CaptureOptions:
    monitor_cmd: list[str]  # e.g. [sys.executable, "-m", "home_lab_monitor"], or a Rust binary
    # mode flags for the monitor command (ticket #18: bare invocation is
    # the desktop shell, so headless parity passes ["--headless"])
    monitor_args: list[str] = field(default_factory=list)
    tick_s: float = 0.5
    min_ticks: int = 3
    timeout_s: float = 30.0
    host: str = "127.0.0.1"


def _free_port(host: str) -> int:
    with socket.socket() as s:
        s.bind((host, 0))
        return int(s.getsockname()[1])


def _get_json(url: str, timeout: float = 5.0) -> Any:
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _post_json(url: str, obj: Any, timeout: float = 5.0) -> Any:
    req = urllib.request.Request(url, data=json.dumps(obj).encode(), headers={"Accept": "application/json", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _write_json(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, indent=2) + "\n", encoding="utf-8")


def _tick_count(db_path: Path) -> int:
    try:
        conn = sqlite3.connect(db_path, timeout=1.0)
        try:
            return int(conn.execute("SELECT COUNT(*) FROM ticks").fetchone()[0])
        finally:
            conn.close()
    except sqlite3.Error:
        return 0  # DB or table not created yet


def _capture_api(base: str, out: Path) -> None:
    _write_json(out / "api/snapshot.json", _get_json(base + "/api/snapshot"))
    _write_json(out / "api/history.json", _get_json(base + "/api/history?window=3600"))
    _write_json(out / "api/turns.json", _get_json(base + "/api/turns"))
    _write_json(out / "api/db.json", _get_json(base + "/api/db"))
    _write_json(out / "api/prune_estimate.json", _post_json(base + "/api/prune/estimate", {"before": 0}))


def _capture_db(db_path: Path, out: Path) -> None:
    conn = sqlite3.connect(db_path, timeout=10.0)
    conn.row_factory = sqlite3.Row
    try:
        _write_json(out / "db/ticks.json", [dict(r) for r in conn.execute("SELECT * FROM ticks ORDER BY ts")])
        _write_json(out / "db/turns.json", [dict(r) for r in conn.execute("SELECT * FROM turns ORDER BY id")])
        names = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
        tables: dict[str, Any] = {}
        for name in names:
            cols = [[r["name"], r["type"], r["notnull"], r["dflt_value"], r["pk"]] for r in conn.execute(f'PRAGMA table_info("{name}")')]
            tables[name] = {"columns": cols}
        indexes = {r["name"]: r["sql"] for r in conn.execute("SELECT name, sql FROM sqlite_master WHERE type='index' AND sql IS NOT NULL ORDER BY name")}
        _write_json(out / "db/schema.json", {"tables": tables, "indexes": indexes})
    finally:
        conn.close()


def _wait_ready(proc: subprocess.Popen[bytes], base: str, db_path: Path, opts: CaptureOptions) -> None:
    deadline = time.monotonic() + opts.timeout_s
    last_err = "no attempt yet"
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            err = proc.stderr.read().decode("utf-8", "replace") if proc.stderr else ""
            raise CaptureError(f"monitor exited early (rc={proc.returncode}):\n{err}")
        try:
            _get_json(base + "/api/snapshot", timeout=1.0)
            if _tick_count(db_path) >= opts.min_ticks:
                return
            last_err = "waiting for ticks"
        except Exception as e:
            last_err = f"{type(e).__name__}: {e}"
        time.sleep(0.1)
    raise CaptureError(f"monitor not ready within {opts.timeout_s:g}s (last: {last_err})")


def _terminate(proc: subprocess.Popen[bytes] | None) -> None:
    if proc is None or proc.poll() is not None:
        return
    proc.send_signal(signal.SIGTERM)
    try:
        proc.communicate(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.communicate()


def capture_bundle(out_dir: Path, opts: CaptureOptions) -> dict[str, Any]:
    """Run the monitor against StubBasalt; record its observable outputs under ``out_dir``; return meta."""
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    started_at = time.time()

    stub = StubBasalt(opts.host)
    threading.Thread(target=stub.serve_forever, daemon=True).start()
    stub_url = f"http://{opts.host}:{stub.server_address[1]}"
    mon_port = _free_port(opts.host)
    base = f"http://{opts.host}:{mon_port}"
    tmp = tempfile.TemporaryDirectory(prefix="parity-db-")
    db_path = Path(tmp.name) / "monitor.db"
    proc: subprocess.Popen[bytes] | None = None
    try:
        proc = subprocess.Popen(
            [*opts.monitor_cmd, *opts.monitor_args, "--basalt-url", stub_url, "--db", str(db_path), "--port", str(mon_port), "--tick", repr(opts.tick_s)],
            cwd=REPO_ROOT,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        _wait_ready(proc, base, db_path, opts)
        _capture_api(base, out)
        _capture_db(db_path, out)
        _write_json(out / "api/prune.json", _post_json(base + "/api/prune", {"before": 0}))  # last: it rewrites the DB
    finally:
        _terminate(proc)
        stub.shutdown()
        stub.server_close()
        tmp.cleanup()

    meta: dict[str, Any] = {
        "monitor_cmd": opts.monitor_cmd,
        "tick_s": opts.tick_s,
        "min_ticks": opts.min_ticks,
        "host": opts.host,
        "fixture_sha256": {name: hashlib.sha256((FIXTURES / name).read_bytes()).hexdigest() for name in FIXTURE_FILES},
        "stub_basalt_url": stub_url,
        "monitor_port": mon_port,
        "python": sys.version.split()[0],
        "platform": sys.platform,
        "started_at": started_at,
        "finished_at": time.time(),
    }
    _write_json(out / "meta.json", meta)
    return meta
