"""Stdlib HTTP server: serves the dashboard page and its JSON API.

API:
- GET  /api/snapshot          — Basalt liveness + latest tick + db info
- GET  /api/history?window=S  — bucketed ticks (window seconds; 0 = all)
- GET  /api/turns?limit=N     — newest turn records first
- GET  /api/db                — file size, row counts, time range
- POST /api/prune/estimate    — {"before": ts} → rows + estimated reclaim
- POST /api/prune             — {"before": ts} → delete older rows + VACUUM
"""

from __future__ import annotations

import json
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from .collector import Collector
from .config import Config
from .store import Store

WEB_DIR = Path(__file__).resolve().parent / "web"
_CONTENT_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "text/javascript; charset=utf-8",
    ".svg": "image/svg+xml",
    ".json": "application/json",
    ".png": "image/png",
    ".ico": "image/x-icon",
}


class MonitorHandler(BaseHTTPRequestHandler):
    server_version = "local-llm-monitor/0.1"
    protocol_version = "HTTP/1.1"
    store: Store
    collector: Collector
    cfg: Config

    def log_message(self, format: str, *args: Any) -> None:  # keep stdout clean
        pass

    # ------------------------------------------------------------- helpers

    def _json(self, obj: Any, code: int = 200) -> None:
        body = json.dumps(obj, default=str).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _file(self, path: Path) -> None:
        try:
            body = path.read_bytes()
        except OSError:
            self._json({"error": "not found"}, 404)
            return
        ctype = _CONTENT_TYPES.get(path.suffix, "application/octet-stream")
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    # --------------------------------------------------------------- routes

    def do_GET(self) -> None:
        u = urlparse(self.path)
        if u.path == "/":
            self._file(WEB_DIR / "index.html")
        elif u.path.startswith("/api/"):
            self._api_get(u)
        else:
            target = (WEB_DIR / u.path.lstrip("/")).resolve()
            if not target.is_relative_to(WEB_DIR.resolve()) or not target.is_file():
                self._json({"error": "not found"}, 404)
                return
            self._file(target)

    def _api_get(self, u) -> None:
        q = parse_qs(u.query)
        try:
            if u.path == "/api/snapshot":
                self._json(
                    {
                        "now": time.time(),
                        "monitor": self.collector.snapshot(),
                        "tick": self.store.latest_tick(),
                        "db": self.store.db_info(),
                    }
                )
            elif u.path == "/api/history":
                raw = q.get("window", ["3600"])[0]
                window = float(raw)
                self._json(self.store.history(None if window <= 0 else window))
            elif u.path == "/api/turns":
                limit = max(1, min(int(q.get("limit", ["100"])[0]), 500))
                self._json({"turns": self.store.turns(limit)})
            elif u.path == "/api/db":
                self._json(self.store.db_info())
            else:
                self._json({"error": "not found"}, 404)
        except Exception as e:
            self._json({"error": f"{type(e).__name__}: {e}"}, 500)

    def do_POST(self) -> None:
        u = urlparse(self.path)
        try:
            length = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(length) or b"{}")
            before = float(body["before"])
            if u.path == "/api/prune/estimate":
                self._json(self.store.prune_estimate(before))
            elif u.path == "/api/prune":
                self._json(self.store.prune(before))
            else:
                self._json({"error": "not found"}, 404)
        except Exception as e:
            self._json({"error": f"{type(e).__name__}: {e}"}, 400)


def make_server(cfg: Config, store: Store, collector: Collector) -> ThreadingHTTPServer:
    handler = type(
        "BoundMonitorHandler",
        (MonitorHandler,),
        {"store": store, "collector": collector, "cfg": cfg},
    )
    httpd = ThreadingHTTPServer((cfg.host, cfg.port), handler)
    httpd.daemon_threads = True
    return httpd
