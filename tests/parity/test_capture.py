"""End-to-end tests for the capture runner, driving the real Python monitor."""

from __future__ import annotations

import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

from .capture import CaptureOptions, capture_bundle
from .stub_basalt import FIXTURES

BUNDLE_FILES = (
    "meta.json",
    "api/snapshot.json",
    "api/history.json",
    "api/turns.json",
    "api/db.json",
    "api/prune_estimate.json",
    "api/prune.json",
    "db/ticks.json",
    "db/turns.json",
    "db/schema.json",
)


class CaptureTest(unittest.TestCase):
    def test_capture_records_observable_outputs(self) -> None:
        out = Path(tempfile.mkdtemp(prefix="parity-capture-"))
        self.addCleanup(shutil.rmtree, out, ignore_errors=True)
        opts = CaptureOptions(monitor_cmd=[sys.executable, "-m", "home_lab_monitor"], tick_s=0.2, min_ticks=2, timeout_s=30)
        meta = capture_bundle(out, opts)

        for rel in BUNDLE_FILES:
            self.assertTrue((out / rel).is_file(), msg=rel)

        ticks = json.loads((out / "db/ticks.json").read_text(encoding="utf-8"))
        self.assertGreaterEqual(len(ticks), opts.min_ticks)

        # expected turn count comes from the captured ring fixture, not from the monitor
        ring = json.loads((FIXTURES / "monitor.json").read_text(encoding="utf-8"))
        expected_turns = sum(1 for r in ring["requests"] if r.get("id"))
        turns = json.loads((out / "db/turns.json").read_text(encoding="utf-8"))
        self.assertEqual(len(turns), expected_turns)

        schema = json.loads((out / "db/schema.json").read_text(encoding="utf-8"))
        self.assertEqual(set(schema["tables"]), {"ticks", "turns"})

        snap = json.loads((out / "api/snapshot.json").read_text(encoding="utf-8"))
        self.assertTrue(snap["monitor"]["up"])
        self.assertIsNotNone(snap["tick"])

        self.assertEqual(meta["monitor_cmd"], opts.monitor_cmd)


if __name__ == "__main__":
    unittest.main()
