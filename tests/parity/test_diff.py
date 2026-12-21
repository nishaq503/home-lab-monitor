"""Tests for the diff runner: two real captures must be green; mutations must be caught; ADR-0002 seam divergences whitelisted."""

from __future__ import annotations

import json
import shutil
import tempfile
import unittest
from pathlib import Path
from typing import Any

from .capture import CaptureOptions, capture_bundle
from .diff import diff_bundles

REPO_ROOT = Path(__file__).resolve().parents[2]
# The diff tests drive the real monitor: the Rust binary (debug build).
RUST_BIN = REPO_ROOT / "src-tauri" / "target" / "debug" / "home-lab-monitor"
_OPTS = CaptureOptions(monitor_cmd=[str(RUST_BIN)], monitor_args=["--headless"], tick_s=0.2, min_ticks=2, timeout_s=30)


def _load(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def _save(path: Path, obj: Any) -> None:
    path.write_text(json.dumps(obj, indent=2) + "\n", encoding="utf-8")


class DiffTest(unittest.TestCase):
    tmp: Path
    a: Path
    b: Path

    @classmethod
    def setUpClass(cls) -> None:
        if not RUST_BIN.is_file():
            raise RuntimeError(
                f"diff tests drive the Rust binary; build it first (cargo build in src-tauri): missing {RUST_BIN}"
            )
        cls.tmp = Path(tempfile.mkdtemp(prefix="parity-diff-"))
        cls.a = cls.tmp / "a"
        cls.b = cls.tmp / "b"
        capture_bundle(cls.a, _OPTS)
        capture_bundle(cls.b, _OPTS)  # a second, independent run: different ts, tick count, file sizes

    @classmethod
    def tearDownClass(cls) -> None:
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def _mutated(self, name: str = "mut") -> Path:
        p = self.tmp / name
        shutil.rmtree(p, ignore_errors=True)
        shutil.copytree(self.a, p)
        return p

    def test_two_real_captures_are_green(self) -> None:
        self.assertEqual(diff_bundles(self.a, self.b), [])

    def test_db_only_diffs_rows_and_schema_without_meta(self) -> None:
        # Ticket #16: a store-only core run has no monitor — the candidate lacks meta/api.
        p = self._mutated("db-only-cand")
        shutil.rmtree(p / "api")
        (p / "meta.json").unlink()
        self.assertEqual(diff_bundles(self.a, p, db_only=True), [])
        # Full mode still requires the monitor-run metadata.
        self.assertTrue(any("meta" in d for d in diff_bundles(self.a, p)))
        # Row mutations stay caught in db_only mode.
        rows = _load(p / "db/ticks.json")
        for r in rows:
            r["gpu_used"] = 1.0
        _save(p / "db/ticks.json", rows)
        self.assertTrue(any("gpu_used" in d for d in diff_bundles(self.a, p, db_only=True)))

    def test_value_mutation_is_red(self) -> None:
        p = self._mutated()
        rows = _load(p / "db/ticks.json")
        for r in rows:
            r["gpu_used"] = 1.0
        _save(p / "db/ticks.json", rows)
        diffs = diff_bundles(self.a, p)
        self.assertTrue(diffs)
        self.assertTrue(any("gpu_used" in d for d in diffs), diffs)

    def test_seam_divergences_are_whitelisted(self) -> None:
        # ADR-0002 reserved divergences: node column, composite PKs, node_name API field, meta table.
        # The Rust candidate carries all four; strip them from a base copy to simulate the
        # Python-era bundle the whitelist was reserved against.
        p = self._mutated()
        ticks = _load(p / "db/ticks.json")
        turns = _load(p / "db/turns.json")
        api_turns = _load(p / "api/turns.json")
        for rows in (ticks, turns, api_turns["turns"]):
            for r in rows:
                r.pop("node", None)
        _save(p / "db/ticks.json", ticks)
        _save(p / "db/turns.json", turns)
        _save(p / "api/turns.json", api_turns)

        snap = _load(p / "api/snapshot.json")
        snap.pop("node_name", None)
        if isinstance(snap.get("tick"), dict):
            snap["tick"].pop("node", None)
        _save(p / "api/snapshot.json", snap)

        schema = _load(p / "db/schema.json")
        for table in ("ticks", "turns"):
            cols = schema["tables"][table]["columns"]
            schema["tables"][table]["columns"] = [c for c in cols if c[0] != "node"]
        schema["tables"].pop("meta", None)
        _save(p / "db/schema.json", schema)

        self.assertEqual(diff_bundles(p, self.a), [])

    def test_undeclared_schema_change_is_red(self) -> None:
        p = self._mutated()
        schema = _load(p / "db/schema.json")
        cols = schema["tables"]["ticks"]["columns"]
        next(c for c in cols if c[0] == "prefill_tok_s")[1] = "TEXT"  # REAL → TEXT
        _save(p / "db/schema.json", schema)
        diffs = diff_bundles(self.a, p)
        self.assertTrue(any("prefill_tok_s" in d for d in diffs), diffs)

    def test_undeclared_api_field_is_red(self) -> None:
        p = self._mutated()
        snap = _load(p / "api/snapshot.json")
        snap["monitor"]["extra"] = 1
        _save(p / "api/snapshot.json", snap)
        diffs = diff_bundles(self.a, p)
        self.assertTrue(any("extra" in d for d in diffs), diffs)

    def test_fixture_mismatch_is_red(self) -> None:
        p = self._mutated()
        meta = _load(p / "meta.json")
        meta["fixture_sha256"]["status.json"] = "0" * 64
        _save(p / "meta.json", meta)
        diffs = diff_bundles(self.a, p)
        self.assertTrue(any("fixture" in d.lower() for d in diffs), diffs)


if __name__ == "__main__":
    unittest.main()
