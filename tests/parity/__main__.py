"""Parity harness CLI: ``uv run python -m tests.parity {capture,diff,baseline,stub}``.

- ``capture`` drives any monitor (Python today, the Rust core tomorrow) against
  StubBasalt and records its observable outputs into a bundle directory.
- ``diff`` compares two bundles; ADR-0002 seam divergences are whitelisted;
  ``--db-only`` compares just the db/ rows and schema (store-only candidates).
- ``baseline`` captures the Python-monitor baseline twice and diffs the runs:
  green proves the baseline is reproducible.
- ``stub`` serves the fixtures standalone (prints the URL, runs until killed):
  store-only parity runs (ticket #16) harvest against it without a monitor.
"""

from __future__ import annotations

import argparse
import shutil
import sys
import tempfile
from pathlib import Path

from .capture import CaptureError, CaptureOptions, capture_bundle
from .diff import diff_bundles
from .stub_basalt import StubBasalt

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_MONITOR = [sys.executable, "-m", "home_lab_monitor"]
DEFAULT_BASELINE = REPO_ROOT / "tests" / "parity" / "baseline"


def _cmd_capture(args: argparse.Namespace) -> int:
    opts = CaptureOptions(monitor_cmd=args.monitor, monitor_args=args.monitor_arg, tick_s=args.tick, min_ticks=args.min_ticks, timeout_s=args.timeout)
    capture_bundle(args.out, opts)
    print(f"captured bundle: {args.out}")
    return 0


def _cmd_diff(args: argparse.Namespace) -> int:
    diffs = diff_bundles(args.base, args.candidate, db_only=args.db_only)
    if diffs:
        print(f"RED: {len(diffs)} divergence(s) between {args.base} and {args.candidate}:")
        for d in diffs:
            print(f"  {d}")
        return 1
    print(f"GREEN: {args.base} matches {args.candidate}")
    return 0


def _cmd_baseline(args: argparse.Namespace) -> int:
    if args.out.exists():
        print(f"refusing to overwrite existing {args.out}; remove it or pass --out", file=sys.stderr)
        return 2
    opts = CaptureOptions(monitor_cmd=args.monitor, monitor_args=args.monitor_arg, tick_s=args.tick, min_ticks=args.min_ticks, timeout_s=args.timeout)
    capture_bundle(args.out, opts)
    print(f"baseline captured: {args.out}")
    tmp = Path(tempfile.mkdtemp(prefix="parity-repro-"))
    try:
        capture_bundle(tmp / "run2", opts)
        diffs = diff_bundles(args.out, tmp / "run2")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    if diffs:
        print("RED: baseline is not reproducible:")
        for d in diffs:
            print(f"  {d}")
        return 1
    print("GREEN: baseline captured and reproducible (two independent runs match)")
    return 0


def _cmd_stub(args: argparse.Namespace) -> int:
    server = StubBasalt(args.host)
    print(f"http://{args.host}:{server.server_address[1]}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="python -m tests.parity", description="Stub-Basalt parity harness (ticket #14).")
    sub = p.add_subparsers(dest="cmd", required=True)

    def add_run_flags(sp: argparse.ArgumentParser) -> None:
        sp.add_argument(
            "--monitor",
            nargs="+",
            default=DEFAULT_MONITOR,
            metavar="ARG",
            help="monitor command; the harness appends --basalt-url/--db/--port/--tick",
        )
        sp.add_argument(
            "--monitor-arg",
            action="append",
            default=[],
            metavar="ARG",
            help="extra argument for the monitor command (e.g. --headless); repeatable",
        )
        sp.add_argument("--tick", type=float, default=0.5, help="tick interval seconds (default: %(default)s)")
        sp.add_argument("--min-ticks", type=int, default=3, help="ticks to wait for before capturing (default: %(default)s)")
        sp.add_argument("--timeout", type=float, default=30.0, help="readiness timeout seconds (default: %(default)s)")

    c = sub.add_parser("capture", help="capture one bundle from a monitor run")
    c.add_argument("--out", required=True, type=Path)
    add_run_flags(c)
    c.set_defaults(func=_cmd_capture)

    d = sub.add_parser("diff", help="compare two capture bundles")
    d.add_argument("base", type=Path)
    d.add_argument("candidate", type=Path)
    d.add_argument(
        "--db-only",
        action="store_true",
        help="compare just the db/ rows and schema (store-only candidates lack meta/api)",
    )
    d.set_defaults(func=_cmd_diff)

    b = sub.add_parser("baseline", help="capture the Python-monitor baseline twice and diff: green = reproducible")
    b.add_argument("--out", type=Path, default=DEFAULT_BASELINE)
    add_run_flags(b)
    b.set_defaults(func=_cmd_baseline)

    s = sub.add_parser("stub", help="serve StubBasalt fixtures standalone; prints the URL, runs until killed")
    s.add_argument("--host", default="127.0.0.1")
    s.set_defaults(func=_cmd_stub)

    args = p.parse_args(argv)
    try:
        return int(args.func(args))
    except CaptureError as e:
        print(f"error: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
