"""Diff runner: compares two capture bundles; empty diff list = green.

Two layers of tolerance, both explicit:

1. Run-dependent artifacts are normalized away — wall-clock timestamps, file
   sizes, and tick counts that vary with run duration. Two correct runs of the
   same monitor never agree on those, so they carry no parity signal.
2. The seam divergences reserved by ADR-0002 are whitelisted: the ``node``
   column on rows, composite PKs, the additive ``node_name`` API field, and
   the ``meta`` table. Everything else is compared exactly.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

# Run-dependent fields per bundle file, as paths into the JSON document.
_VOLATILE: dict[str, list[tuple[str, ...]]] = {
    "api/snapshot.json": [
        ("now",),
        ("monitor", "last_ok_at"),
        ("monitor", "age_s"),
        ("tick", "ts"),
        ("db", "file_bytes"),
        ("db", "ticks"),
        ("db", "oldest_ts"),
        ("db", "newest_ts"),
    ],
    "api/db.json": [("file_bytes",), ("ticks",), ("oldest_ts",), ("newest_ts",)],
    "api/prune_estimate.json": [("total_rows",), ("file_bytes",)],
    "api/prune.json": [("bytes_before",), ("bytes_after",)],
}

_API_FILES = ("api/snapshot.json", "api/history.json", "api/turns.json", "api/db.json", "api/prune_estimate.json", "api/prune.json")
_ROW_FILES = ("db/ticks.json", "db/turns.json")


def _load(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def _canonical(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True)


def _del_path(obj: Any, parts: tuple[str, ...]) -> None:
    """Delete ``obj[parts]`` in place, if present."""
    if not isinstance(obj, dict):
        return
    key, *rest = parts
    if rest:
        _del_path(obj.get(key), tuple(rest))
    else:
        obj.pop(key, None)


def _strip_key(rows: Any, key: str) -> None:
    if isinstance(rows, list):
        for row in rows:
            if isinstance(row, dict):
                row.pop(key, None)


def _dedupe_sorted(rows: list[Any]) -> list[Any]:
    seen: set[str] = set()
    uniq: list[Any] = []
    for row in rows:
        k = _canonical(row)
        if k not in seen:
            seen.add(k)
            uniq.append(row)
    uniq.sort(key=_canonical)
    return uniq


def _deep_diff(a: Any, b: Any, path: str, out: list[str], extra_keys: frozenset[str] = frozenset()) -> None:
    if isinstance(a, dict) and isinstance(b, dict):
        for k in sorted(a):
            if k not in b:
                out.append(f"{path}.{k}: missing in candidate")
            else:
                _deep_diff(a[k], b[k], f"{path}.{k}", out, extra_keys)
        for k in sorted(b):
            if k not in a and k not in extra_keys:
                out.append(f"{path}.{k}: unexpected extra key in candidate")
    elif isinstance(a, list) and isinstance(b, list):
        if len(a) != len(b):
            out.append(f"{path}: length {len(a)} != {len(b)}")
        for i, (x, y) in enumerate(zip(a, b, strict=False)):
            _deep_diff(x, y, f"{path}[{i}]", out, extra_keys)
    elif a != b:
        out.append(f"{path}: {a!r} != {b!r}")


def _diff_api_file(rel: str, a: Any, b: Any, out: list[str]) -> None:
    for parts in _VOLATILE.get(rel, []):
        _del_path(a, parts)
        _del_path(b, parts)
    extra: frozenset[str] = frozenset()
    if rel == "api/snapshot.json":
        # ADR-0002: additive node_name field; the latest-tick row may carry the node column.
        extra = frozenset({"node_name"})
        _strip_key([a["tick"]] if isinstance(a.get("tick"), dict) else [], "node")
        _strip_key([b["tick"]] if isinstance(b.get("tick"), dict) else [], "node")
    elif rel == "api/turns.json":
        _strip_key(a.get("turns"), "node")
        _strip_key(b.get("turns"), "node")
    elif rel == "api/history.json":
        # bucket boundary `t` is wall-clock derived; the bucket values carry the parity signal
        for doc in (a, b):
            pts = doc.get("points")
            if isinstance(pts, list):
                _strip_key(pts, "t")
                doc["points"] = _dedupe_sorted(pts)
    _deep_diff(a, b, rel, out, extra)


def _diff_rows_file(rel: str, a: Any, b: Any, out: list[str]) -> None:
    if rel == "db/ticks.json":
        # ts is wall-clock; node column whitelisted; identical gauges repeat every tick
        a, b = _dedupe_sorted(_stripped(a, "ts", "node")), _dedupe_sorted(_stripped(b, "ts", "node"))
    else:
        a, b = _stripped(a, "node"), _stripped(b, "node")
    _deep_diff(a, b, rel, out)


def _stripped(rows: Any, *keys: str) -> Any:
    for key in keys:
        _strip_key(rows, key)
    return rows


def _diff_table(name: str, ta: dict[str, Any], tb: dict[str, Any], out: list[str]) -> None:
    ca = {row[0]: row for row in ta["columns"]}
    cb = {row[0]: row for row in tb["columns"]}
    for col in sorted(ca):
        if col not in cb:
            out.append(f"db/schema.json tables.{name}.columns.{col}: missing in candidate")
        elif ca[col][1:4] != cb[col][1:4]:  # type, notnull and default must match exactly
            out.append(f"db/schema.json tables.{name}.columns.{col}: {ca[col][1:4]} != {cb[col][1:4]}")
    for col in sorted(cb):
        if col not in ca and col != "node":  # ADR-0002: node column reserved
            out.append(f"db/schema.json tables.{name}.columns.{col}: undeclared new column")
    pka = [row[0] for row in ta["columns"] if row[4] and row[0] != "node"]  # ADR-0002: composite PKs reserved
    pkb = [row[0] for row in tb["columns"] if row[4] and row[0] != "node"]  # ADR-0002: composite PKs reserved
    if pka != pkb:
        out.append(f"db/schema.json tables.{name}.pk: {pka} != {pkb}")


def _diff_schema(a: dict[str, Any], b: dict[str, Any], out: list[str]) -> None:
    ta, tb = a.get("tables", {}), b.get("tables", {})
    for name in sorted(ta):
        if name not in tb:
            out.append(f"db/schema.json tables.{name}: missing in candidate")
        else:
            _diff_table(name, ta[name], tb[name], out)
    for name in sorted(tb):
        if name not in ta and name != "meta":  # ADR-0002: meta table reserved
            out.append(f"db/schema.json tables.{name}: undeclared new table")
    ia, ib = a.get("indexes", {}), b.get("indexes", {})
    for name in sorted(ia):
        if name not in ib:
            out.append(f"db/schema.json indexes.{name}: missing in candidate")
        elif ia[name] != ib[name]:
            out.append(f"db/schema.json indexes.{name}: sql differs")
    for name in sorted(ib):
        if name not in ia:
            out.append(f"db/schema.json indexes.{name}: undeclared new index")


def diff_bundles(base_dir: Path, cand_dir: Path, db_only: bool = False) -> list[str]:
    """Compare two capture bundles; returns the list of divergences (empty = green).

    ``db_only`` compares just the ``db/`` rows and schema — for cores that
    write the store but expose no HTTP API yet (ticket #16); the monitor-run
    metadata (meta.json fixture hashes, api/ files) does not exist, so those
    checks are skipped.
    """
    base, cand = Path(base_dir), Path(cand_dir)
    out: list[str] = []
    rels: tuple[str, ...]
    if db_only:
        rels = _ROW_FILES
    else:
        try:
            fa, fb = _load(base / "meta.json"), _load(cand / "meta.json")
        except (OSError, json.JSONDecodeError) as e:
            return [f"meta.json: unreadable ({e})"]
        if fa.get("fixture_sha256") != fb.get("fixture_sha256"):
            return ["meta.fixture_sha256: bundles were captured against different fixtures; comparison is meaningless"]
        rels = (*_API_FILES, *_ROW_FILES)
    for rel in rels:
        try:
            a, b = _load(base / rel), _load(cand / rel)
        except (OSError, json.JSONDecodeError) as e:
            out.append(f"{rel}: unreadable ({e})")
            continue
        if rel.startswith("api/"):
            _diff_api_file(rel, a, b, out)
        else:
            _diff_rows_file(rel, a, b, out)
    try:
        _diff_schema(_load(base / "db/schema.json"), _load(cand / "db/schema.json"), out)
    except (OSError, json.JSONDecodeError) as e:
        out.append(f"db/schema.json: unreadable ({e})")
    return out
