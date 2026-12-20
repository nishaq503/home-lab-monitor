"""SQLite storage: one-second gauge ticks and per-request turn records.

Two tables:
- ``ticks``  — one row per successful Basalt poll (gauges, counters, state).
- ``turns``  — one row per Basalt request, harvested from ``/api/monitor``
  (Basalt's own ring keeps only the latest 100; this table is the history).

Writes come from the collector thread only; server threads read through
fresh connections (WAL mode allows concurrent readers).
"""

from __future__ import annotations

import contextlib
import os
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

# Tick columns in schema order. ts (unix seconds, REAL) is the primary key.
TICK_COLUMNS: list[str] = [
    # live speeds (tok/s)
    "prefill_tok_s",
    "decode_tok_s",
    "slot_tok_s",
    # context / KV
    "kv_used",
    "kv_capacity",
    "kv_peak",
    "max_context",
    "slot_ctx",
    "slot_reused",
    "cache_pct",
    # VRAM
    "gpu_used",
    "gpu_total",
    "gpu_peak",
    "gpu_experts",
    "gpu_kv",
    "gpu_other",
    "gpu_util",
    "gpu_temp",
    "gpu_power",
    # system RAM
    "ram_used",
    "ram_total",
    "ram_experts",
    "ram_page_cache",
    "ram_other",
    # expert tiers
    "look_vram",
    "look_ram",
    "look_ssd",
    "look_peer",
    "expert_hit_pct",
    "expert_slots",
    # health counters (cumulative unless *_now)
    "preemptions_total",
    "preempted_now",
    "kv_refused_admit",
    "kv_refused_grow",
    "queue_refused_full",
    "queue_refused_timeout",
    "running",
    "waiting",
    "slots",
    "conv_parked",
    "conv_bytes",
    "conv_restores",
    "conv_evictions",
    # speculative decoding + token totals
    "draft_total",
    "draft_accepted",
    "draft_acc_pct",
    "prompt_tokens_total",
    "generation_tokens_total",
    # state
    "model_state",
    "uptime_s",
    "requests_total",
    "in_flight",
]

_REAL = {
    "prefill_tok_s",
    "decode_tok_s",
    "slot_tok_s",
    "cache_pct",
    "gpu_util",
    "gpu_temp",
    "gpu_power",
    "expert_hit_pct",
    "draft_acc_pct",
    "uptime_s",
}
_TEXT = {"model_state"}

# Turn columns; id (Basalt's request id) is the primary key.
TURN_COLUMNS: list[str] = [
    "id",
    "started_at",
    "finished_at",
    "state",
    "http_status",
    "path",
    "stream",
    "error",
    "prompt_tokens",
    "cached_tokens",
    "completion_tokens",
    "reasoning_tokens",
    "prompt_n",
    "cache_n",
    "prompt_ms",
    "prompt_per_second",
    "predicted_n",
    "predicted_ms",
    "predicted_per_second",
    "wallclock_s",
    "first_token_s",
    "draft_n",
    "draft_n_accepted",
]

# Columns returned by /api/history (the chart payload).
HISTORY_COLUMNS: list[str] = [
    "prefill_tok_s",
    "decode_tok_s",
    "slot_tok_s",
    "kv_used",
    "kv_capacity",
    "slot_ctx",
    "cache_pct",
    "gpu_used",
    "gpu_total",
    "gpu_experts",
    "gpu_kv",
    "gpu_other",
    "gpu_util",
    "gpu_temp",
    "gpu_power",
    "ram_used",
    "ram_total",
    "ram_experts",
    "ram_page_cache",
    "ram_other",
    "expert_hit_pct",
    "expert_slots",
    "conv_bytes",
    "running",
    "waiting",
    "draft_acc_pct",
]


def _schema() -> str:
    tick_cols = ",\n".join(f"    {c} {'TEXT' if c in _TEXT else 'REAL' if c in _REAL else 'INTEGER'}" for c in TICK_COLUMNS)
    return f"""
CREATE TABLE IF NOT EXISTS ticks (
    ts REAL PRIMARY KEY,
{tick_cols}
);
CREATE TABLE IF NOT EXISTS turns (
    id TEXT PRIMARY KEY,
    started_at REAL,
    finished_at REAL,
    state TEXT,
    http_status INTEGER,
    path TEXT,
    stream INTEGER,
    error TEXT,
    prompt_tokens INTEGER,
    cached_tokens INTEGER,
    completion_tokens INTEGER,
    reasoning_tokens INTEGER,
    prompt_n INTEGER,
    cache_n INTEGER,
    prompt_ms REAL,
    prompt_per_second REAL,
    predicted_n INTEGER,
    predicted_ms REAL,
    predicted_per_second REAL,
    wallclock_s REAL,
    first_token_s REAL,
    draft_n INTEGER,
    draft_n_accepted INTEGER
);
CREATE INDEX IF NOT EXISTS idx_turns_started ON turns (started_at);
"""


def _db_bytes(path: str) -> int:
    """Size of the DB file plus its WAL/SHM siblings.

    In WAL mode most data lives in ``-wal`` until a checkpoint; reporting
    only the main file would understate the database the user is pruning.
    """
    total = 0
    for suffix in ("", "-wal", "-shm"):
        with contextlib.suppress(OSError):
            total += os.path.getsize(path + suffix)
    return total


class Store:
    def __init__(self, path: str | Path):
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._write = sqlite3.connect(self.path, timeout=10.0, check_same_thread=False)
        self._write.row_factory = sqlite3.Row
        self._write.execute("PRAGMA journal_mode=WAL")
        self._write.execute("PRAGMA synchronous=NORMAL")
        with self._lock:
            self._write.executescript(_schema())
            self._write.commit()

    # ---------------------------------------------------------------- writes

    def record_tick(self, tick: dict[str, Any]) -> None:
        cols = ["ts", *TICK_COLUMNS]
        sql = f"INSERT OR REPLACE INTO ticks ({', '.join(cols)}) VALUES ({', '.join('?' for _ in cols)})"
        row = [tick.get("ts", time.time()), *[tick.get(c) for c in TICK_COLUMNS]]
        with self._lock:
            self._write.execute(sql, row)
            self._write.commit()

    def upsert_turns(self, rows: list[dict[str, Any]]) -> None:
        rows = [r for r in rows if r.get("id")]
        if not rows:
            return
        sql = f"INSERT OR REPLACE INTO turns ({', '.join(TURN_COLUMNS)}) VALUES ({', '.join('?' for _ in TURN_COLUMNS)})"
        with self._lock:
            self._write.executemany(sql, [[r.get(c) for c in TURN_COLUMNS] for r in rows])
            self._write.commit()

    # ----------------------------------------------------------------- reads

    def _query(self, sql: str, args: tuple = ()) -> list[sqlite3.Row]:
        conn = sqlite3.connect(self.path, timeout=10.0)
        conn.row_factory = sqlite3.Row
        try:
            return conn.execute(sql, args).fetchall()
        finally:
            conn.close()

    def latest_tick(self) -> dict[str, Any] | None:
        rows = self._query("SELECT * FROM ticks ORDER BY ts DESC LIMIT 1")
        return dict(rows[0]) if rows else None

    def turns(self, limit: int = 100) -> list[dict[str, Any]]:
        rows = self._query("SELECT * FROM turns ORDER BY started_at DESC LIMIT ?", (limit,))
        return [dict(r) for r in rows]

    def history(self, window_s: float | None, max_points: int = 600) -> dict[str, Any]:
        """Bucketed tick history, newest ``window_s`` (None/0 = everything)."""
        now = time.time()
        row = self._query("SELECT MIN(ts) AS lo, MAX(ts) AS hi, COUNT(*) AS n FROM ticks")[0]
        if not row["n"]:
            return {"window_s": window_s, "bucket_s": 1.0, "points": []}
        span = window_s if window_s and window_s > 0 else max(now - (row["lo"] or now), 1.0)
        since = now - span
        bucket = max(1.0, span / max_points)
        aggs = ", ".join(f"AVG({c}) AS {c}" for c in HISTORY_COLUMNS)
        sql = f"SELECT CAST(ts / ? AS INTEGER) * ? AS t, {aggs} FROM ticks WHERE ts >= ? GROUP BY t ORDER BY t"
        rows = self._query(sql, (bucket, bucket, since))
        points = []
        for r in rows:
            p: dict[str, Any] = {"t": float(r["t"])}
            for c in HISTORY_COLUMNS:
                v = r[c]
                p[c] = round(v, 3) if isinstance(v, float) else v
            points.append(p)
        return {"window_s": span, "bucket_s": bucket, "points": points}

    def db_info(self) -> dict[str, Any]:
        size = _db_bytes(self.path)
        t = self._query("SELECT COUNT(*) AS n, MIN(ts) AS lo, MAX(ts) AS hi FROM ticks")[0]
        u = self._query("SELECT COUNT(*) AS n, MIN(started_at) AS lo, MAX(started_at) AS hi FROM turns")[0]
        los = [x for x in (t["lo"], u["lo"]) if x is not None]
        his = [x for x in (t["hi"], u["hi"]) if x is not None]
        return {
            "file_bytes": size,
            "ticks": t["n"],
            "turns": u["n"],
            "oldest_ts": min(los) if los else None,
            "newest_ts": max(his) if his else None,
        }

    # ---------------------------------------------------------------- prune

    def prune_estimate(self, before: float) -> dict[str, Any]:
        """Rows older than ``before`` plus an approximate reclaim estimate.

        The estimate spreads the current file size evenly over all rows —
        good enough to decide whether to prune, and clearly an estimate.
        """
        ticks_n = self._query("SELECT COUNT(*) AS n FROM ticks WHERE ts < ?", (before,))[0]["n"]
        turns_n = self._query("SELECT COUNT(*) AS n FROM turns WHERE started_at < ?", (before,))[0]["n"]
        total = self._query("SELECT (SELECT COUNT(*) FROM ticks) + (SELECT COUNT(*) FROM turns) AS n")[0]["n"]
        size = _db_bytes(self.path)
        est = int(size * (ticks_n + turns_n) / total) if total else 0
        return {
            "before": before,
            "ticks": ticks_n,
            "turns": turns_n,
            "total_rows": total,
            "file_bytes": size,
            "est_bytes_reclaimed": max(est, 0),
        }

    def prune(self, before: float) -> dict[str, Any]:
        """Delete everything older than ``before`` and VACUUM to reclaim."""
        bytes_before = _db_bytes(self.path)
        with self._lock:
            ticks_n = self._write.execute("DELETE FROM ticks WHERE ts < ?", (before,)).rowcount
            turns_n = self._write.execute("DELETE FROM turns WHERE started_at < ?", (before,)).rowcount
            self._write.commit()
            self._write.execute("VACUUM")
        bytes_after = _db_bytes(self.path)
        return {
            "deleted_ticks": ticks_n,
            "deleted_turns": turns_n,
            "bytes_before": bytes_before,
            "bytes_after": bytes_after,
        }
