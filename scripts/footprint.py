"""Idle-footprint sampler for the nightly footprint-trend job (ticket #23).

Method (the #3/#12 spike convention, docs/research/freeze-python-backend.md):
tree PSS = ``/proc/<pid>/smaps_rollup`` ``Pss`` summed over the process
tree (main process + WebKit children); secondary = the main process's
private RSS (``Private_Clean`` + ``Private_Dirty``). ``measure`` waits for
the dashboard to answer, idles, then reports the median of N samples.
Read-only: nothing here touches the monitored app's state.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any


def parse_rollup(text: str) -> dict[str, int]:
    """smaps_rollup ``Key:  N kB`` lines into a KiB dict."""
    fields: dict[str, int] = {}
    for line in text.splitlines():
        key, sep, rest = line.partition(":")
        if not sep:
            continue
        rest = rest.strip()
        if rest.endswith(" kB"):
            fields[key.strip()] = int(rest[:-3])
    return fields


def read_rollup(root: Path, pid: int) -> dict[str, int]:
    return parse_rollup((root / str(pid) / "smaps_rollup").read_text())


def process_tree(root: Path, pid: int) -> list[int]:
    """``pid`` plus all descendants, via the ppid field of every stat file.

    ``comm`` may contain spaces and parentheses, so the numeric fields
    start after the LAST ``)``. Processes that exit mid-walk are skipped:
    the tree is a snapshot, races are noise.
    """
    children: dict[int, list[int]] = {}
    for entry in root.iterdir():
        if not entry.name.isdigit():
            continue
        try:
            stat = (entry / "stat").read_text()
        except OSError:
            continue
        fields = stat[stat.rindex(")") + 2 :].split()
        children.setdefault(int(fields[1]), []).append(int(entry.name))
    found: list[int] = []
    stack = [pid]
    while stack:
        current = stack.pop()
        found.append(current)
        stack.extend(children.get(current, []))
    return sorted(found)


def sample(root: Path, pid: int) -> dict[str, Any]:
    """One measurement: tree PSS, main-process private RSS, tree pids."""
    pids = process_tree(root, pid)
    main = read_rollup(root, pid)  # a vanished main process is a hard error
    tree_pss = 0
    for member in pids:
        try:
            tree_pss += read_rollup(root, member).get("Pss", 0)
        except OSError:
            continue  # child exited between walk and read: skip, keep going
    return {
        "pid": pid,
        "tree_pss_kib": tree_pss,
        "private_rss_kib": main.get("Private_Clean", 0) + main.get("Private_Dirty", 0),
        "pids": pids,
    }


def wait_ready(url: str, timeout_s: float) -> float:
    """Seconds until ``url`` answers 200; exits when it never does."""
    start = time.monotonic()
    deadline = start + timeout_s
    while True:
        try:
            with urllib.request.urlopen(url, timeout=5) as response:
                if response.status == 200:
                    return time.monotonic() - start
        except urllib.error.URLError, OSError:
            pass
        if time.monotonic() >= deadline:
            raise SystemExit(f"dashboard {url} not ready within {timeout_s}s")
        time.sleep(1.0)


def summarize(samples: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "median_tree_pss_kib": statistics.median(s["tree_pss_kib"] for s in samples),
        "median_private_rss_kib": statistics.median(s["private_rss_kib"] for s in samples),
        "tree_pss_kib": [s["tree_pss_kib"] for s in samples],
        "private_rss_kib": [s["private_rss_kib"] for s in samples],
        "pids": samples[-1]["pids"],
    }


def measure(root: Path, pid: int, url: str, wait_s: float, samples_n: int, ready_timeout_s: float) -> dict[str, Any]:
    ready_s = wait_ready(url, ready_timeout_s)
    time.sleep(wait_s)
    samples = [sample(root, pid) for _ in range(samples_n)]
    return {"ready_s": round(ready_s, 1), "wait_s": wait_s, **summarize(samples)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="footprint", description="Idle-footprint sampler (ticket #23).")
    sub = parser.add_subparsers(dest="command", required=True)

    p_sample = sub.add_parser("sample", help="one tree-PSS / private-RSS sample as JSON")
    p_sample.add_argument("--pid", type=int, required=True)
    p_sample.add_argument("--root", type=Path, default=Path("/proc"), help="procfs root (tests use a fake tree)")

    p_measure = sub.add_parser("measure", help="wait for the dashboard, idle, then median N samples")
    p_measure.add_argument("--pid", type=int, required=True)
    p_measure.add_argument("--url", required=True, help="dashboard URL to wait for (200 = ready)")
    p_measure.add_argument("--wait", type=float, default=60.0, help="idle seconds before sampling")
    p_measure.add_argument("--samples", type=int, default=3)
    p_measure.add_argument("--ready-timeout", type=float, default=120.0)
    p_measure.add_argument("--root", type=Path, default=Path("/proc"))

    args = parser.parse_args(argv)
    if args.command == "measure" and args.samples < 1:
        parser.error("--samples must be >= 1")
    try:
        if args.command == "sample":
            result: Any = sample(args.root, args.pid)
        else:
            result = measure(args.root, args.pid, args.url, args.wait, args.samples, args.ready_timeout)
    except OSError as exc:
        print(f"footprint: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
