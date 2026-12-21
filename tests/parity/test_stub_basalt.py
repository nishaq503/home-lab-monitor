"""Tests for the Stub-Basalt fixture server."""

from __future__ import annotations

import re
import subprocess
import sys
import threading
import unittest
import urllib.request
from pathlib import Path

from .stub_basalt import FIXTURES, StubBasalt

REPO_ROOT = Path(__file__).resolve().parents[2]
ROUTES = {
    "/metrics?format=prometheus": "metrics.prom",
    "/v1/status": "status.json",
    "/slots": "slots.json",
    "/api/monitor": "monitor.json",
}
# The five label-sliced families the spec names (research: rewrite-backend-estimate.md).
SLICED = {
    "basalt_gpu_memory_part_bytes": {"part": {"experts", "kv", "other"}},
    "basalt_ram_part_bytes": {"part": {"experts", "page_cache", "other"}},
    "basalt_expert_lookups_total": {"tier": {"vram", "ram", "ssd", "peer"}},
    "basalt_kv_refused_total": {"reason": {"admit", "grow"}},
    "basalt_queue_refused_total": {"reason": {"full", "timeout"}},
}


def _metric_lines() -> list[str]:
    text = (FIXTURES / "metrics.prom").read_text(encoding="utf-8")
    return [ln for ln in text.splitlines() if ln and not ln.startswith("#")]


class StubBasaltTest(unittest.TestCase):
    server: StubBasalt
    base: str

    @classmethod
    def setUpClass(cls) -> None:
        cls.server = StubBasalt()
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()
        cls.base = f"http://127.0.0.1:{cls.server.server_address[1]}"

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.shutdown()
        cls.server.server_close()

    def test_serves_the_four_monitored_endpoints_byte_for_byte(self) -> None:
        for path, fixture in ROUTES.items():
            with urllib.request.urlopen(self.base + path, timeout=5) as resp:
                self.assertEqual(resp.read(), (FIXTURES / fixture).read_bytes(), msg=path)

    def test_stub_subcommand_prints_url_and_serves(self) -> None:
        proc = subprocess.Popen(
            [sys.executable, "-m", "tests.parity", "stub"],
            cwd=REPO_ROOT,
            stdout=subprocess.PIPE,
            text=True,
        )
        try:
            assert proc.stdout is not None
            url = proc.stdout.readline().strip()
            self.assertRegex(url, r"^http://127\.0\.0\.1:\d+$")
            with urllib.request.urlopen(url + "/v1/status", timeout=5) as resp:
                self.assertEqual(resp.read(), (FIXTURES / "status.json").read_bytes())
        finally:
            proc.terminate()
            proc.communicate()

    def test_metrics_fixture_covers_every_consumed_family(self) -> None:
        collector_rs = (REPO_ROOT / "src-tauri" / "src" / "collector.rs").read_text(encoding="utf-8")
        # Production code only: the unit tests below `#[cfg(test)]` name synthetic families.
        collector_rs = collector_rs.split("#[cfg(test)]")[0]
        consumed = set(re.findall(r'"(basalt_[a-z_]+)"', collector_rs))
        self.assertEqual(len(consumed), 35, msg="spec #13 pins 35 consumed basalt_* families")
        served = {ln.split()[0].split("{")[0] for ln in _metric_lines()}
        self.assertEqual(consumed - served, set(), msg="fixture missing consumed families")

    def test_metrics_fixture_covers_every_label_slice(self) -> None:
        seen: dict[str, dict[str, set[str]]] = {}
        for ln in _metric_lines():
            name, sep, rest = ln.partition("{")
            if name in SLICED and sep:
                for label, value in re.findall(r'(\w+)="([^"]*)"', rest):
                    seen.setdefault(name, {}).setdefault(label, set()).add(value)
        for family, labels in SLICED.items():
            for label, values in labels.items():
                self.assertEqual(values - seen.get(family, {}).get(label, set()), set(), msg=f"{family} {{{label}=…}}")
