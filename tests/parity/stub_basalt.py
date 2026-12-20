"""Stub-Basalt fixture server: the four monitored endpoints, byte-for-byte from captured fixtures.

Fixtures under ``fixtures/`` are recorded responses from a live Basalt v0.10.0
(single capture pass, 2026-12-20); they double as the Engine-collector trait's
contract tests once the Rust core lands (ADR-0002). ``/metrics`` serves the
Prometheus capture for any query — the monitor only ever asks for
``?format=prometheus``.
"""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

FIXTURES = Path(__file__).resolve().parent / "fixtures"

_ROUTES: dict[str, tuple[str, str]] = {
    "/metrics": ("metrics.prom", "text/plain; charset=utf-8"),
    "/v1/status": ("status.json", "application/json"),
    "/slots": ("slots.json", "application/json"),
    "/api/monitor": ("monitor.json", "application/json"),
}


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: object) -> None:  # keep test output clean
        pass

    def do_GET(self) -> None:
        route = _ROUTES.get(urlparse(self.path).path)
        if route is None:
            self.send_error(404)
            return
        fixture, ctype = route
        body = (FIXTURES / fixture).read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class StubBasalt(ThreadingHTTPServer):
    """Serves captured Basalt responses on an ephemeral port (pass ``port=0``)."""

    def __init__(self, host: str = "127.0.0.1", port: int = 0):
        super().__init__((host, port), _Handler)
        self.daemon_threads = True
