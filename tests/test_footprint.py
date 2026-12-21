"""Tests for scripts/footprint.py — the footprint-trend sampler (ticket #23).

Black-box: the CLI is driven as a subprocess against a fake /proc tree and
a throwaway HTTP server; nothing here touches a real process tree.
"""

from __future__ import annotations

import http.server
import json
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPT = REPO_ROOT / "scripts" / "footprint.py"

SMAPS_TEMPLATE = """\
00400000-7f8e12345000 ---p 00000000 00:00 0
Size:             123456 kB
Rss:               50000 kB
Pss:               {pss} kB
Pss_Dirty:         40000 kB
Shared_Clean:       5000 kB
Shared_Dirty:       1000 kB
Private_Clean:     {private_clean} kB
Private_Dirty:     {private_dirty} kB
Anonymous:         45000 kB
"""


def write_proc(root: Path, pid: int, ppid: int, comm: str, pss: int, private_clean: int = 0, private_dirty: int = 0) -> None:
    proc = root / str(pid)
    proc.mkdir(parents=True)
    stat = f"{pid} ({comm}) S {ppid} 0 0 -1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0"
    (proc / "stat").write_text(stat)
    (proc / "smaps_rollup").write_text(SMAPS_TEMPLATE.format(pss=pss, private_clean=private_clean, private_dirty=private_dirty))


def run_script(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run([sys.executable, str(SCRIPT), *args], capture_output=True, text=True, timeout=120)


class _ReadyHandler(http.server.BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802 - stdlib naming
        self.send_response(200)
        self.end_headers()

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002 - stdlib naming
        pass


class SampleTest(unittest.TestCase):
    def test_sample_sums_tree_pss_and_private_rss(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_proc(root, 100, 1, "home-lab-monitor", pss=1000, private_clean=2000, private_dirty=3000)
            write_proc(root, 101, 100, "WebKitWebProcess", pss=2000)
            write_proc(root, 102, 101, "WebKitNetworkProcess", pss=3000)
            write_proc(root, 103, 100, "WebKit Web Process", pss=4000)
            write_proc(root, 200, 1, "unrelated", pss=999999)
            result = run_script("sample", "--pid", "100", "--root", str(root))
        self.assertEqual(result.returncode, 0, result.stderr)
        payload = json.loads(result.stdout)
        self.assertEqual(payload["tree_pss_kib"], 10000)
        self.assertEqual(payload["private_rss_kib"], 5000)
        self.assertEqual(payload["pids"], [100, 101, 102, 103])

    def test_sample_skips_child_vanished_midwalk(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_proc(root, 100, 1, "home-lab-monitor", pss=1000, private_clean=10, private_dirty=10)
            write_proc(root, 101, 100, "WebKitWebProcess", pss=2000)
            (root / "101" / "smaps_rollup").unlink()  # exited between walk and read
            result = run_script("sample", "--pid", "100", "--root", str(root))
        self.assertEqual(result.returncode, 0, result.stderr)
        payload = json.loads(result.stdout)
        self.assertEqual(payload["tree_pss_kib"], 1000)

    def test_sample_missing_main_process_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            result = run_script("sample", "--pid", "999", "--root", tmp)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("999", result.stderr)


class MeasureTest(unittest.TestCase):
    def test_measure_waits_idles_and_medians(self) -> None:
        server = http.server.HTTPServer(("127.0.0.1", 0), _ReadyHandler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_proc(root, 100, 1, "home-lab-monitor", pss=1000, private_clean=20, private_dirty=30)
            write_proc(root, 101, 100, "WebKitWebProcess", pss=2000)
            result = run_script(
                "measure",
                "--pid",
                "100",
                "--root",
                str(root),
                "--url",
                f"http://127.0.0.1:{server.server_address[1]}/",
                "--wait",
                "0",
                "--samples",
                "3",
                "--ready-timeout",
                "10",
            )
        self.assertEqual(result.returncode, 0, result.stderr)
        payload = json.loads(result.stdout)
        self.assertEqual(payload["median_tree_pss_kib"], 3000)
        self.assertEqual(payload["median_private_rss_kib"], 50)
        self.assertEqual(payload["tree_pss_kib"], [3000, 3000, 3000])
        self.assertEqual(len(payload["private_rss_kib"]), 3)
        self.assertEqual(payload["wait_s"], 0)
        self.assertGreaterEqual(payload["ready_s"], 0)

    def test_measure_fails_when_dashboard_never_ready(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            result = run_script(
                "measure",
                "--pid",
                "1",
                "--root",
                tmp,
                "--url",
                "http://127.0.0.1:9/",
                "--wait",
                "0",
                "--samples",
                "1",
                "--ready-timeout",
                "2",
            )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("not ready", result.stderr)


if __name__ == "__main__":
    unittest.main()
