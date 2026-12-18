"""
Tiny benchmark logger shared by every stack.

All timings in this repo land in one of three CSVs with the same schema, so the
Power BI benchmark page and docs/tool_comparison.md read a single shape:

    build_log.csv   how long it took to *create* each layer (human + agent time)
    deploy_log.csv  infra/provisioning steps (docker up, bundle deploy, fabric items)
    run_log.csv     pipeline task durations pulled from each platform's API

Usage
-----
Time a shell command (wall clock):
    python benchmarks/bench.py run --log deploy --stack airflow_dbt --step compose_build -- docker compose build

Record an interval you measured elsewhere (e.g. a build milestone):
    python benchmarks/bench.py record --log build --stack airflow_dbt --step silver \
        --started-at 2026-12-18T05:40:00Z --ended-at 2026-12-18T06:10:00Z

Collectors in benchmarks/collectors/ call `append_rows()` directly.
"""

from __future__ import annotations

import argparse
import csv
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Mapping

BENCH_DIR = Path(__file__).resolve().parent

FIELDS = [
    "stack", "phase", "step", "run_number", "run_type", "started_at", "ended_at",
    "duration_sec", "rows_processed", "source", "status", "notes",
]

LOG_FILES = {
    "build": BENCH_DIR / "build_log.csv",
    "deploy": BENCH_DIR / "deploy_log.csv",
    "run": BENCH_DIR / "run_log.csv",
}


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")[:-4] + "Z"


def parse_iso(value: str) -> datetime:
    """Parse ISO-8601; timestamps without an offset are UTC.

    Fabric's job API returns e.g. "2026-12-18T06:30:22.85" (UTC, no 'Z');
    treating that as local time silently shifts every duration window.
    """
    ts = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)


def append_rows(log: str, rows: Iterable[Mapping]) -> None:
    path = LOG_FILES[log]
    new_file = not path.exists() or path.stat().st_size == 0
    with open(path, "a", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=FIELDS, extrasaction="ignore")
        if new_file:
            writer.writeheader()
        for row in rows:
            writer.writerow({k: row.get(k, "") for k in FIELDS})


def _cmd_run(args: argparse.Namespace) -> int:
    started = utc_now()
    proc = subprocess.run(args.command, check=False)
    ended = utc_now()
    append_rows(args.log, [{
        "stack": args.stack, "phase": args.log, "step": args.step,
        "run_number": args.run_number, "run_type": args.run_type,
        "started_at": iso(started), "ended_at": iso(ended),
        "duration_sec": round((ended - started).total_seconds(), 2),
        "source": "wallclock", "status": "success" if proc.returncode == 0 else "failed",
        "notes": args.notes or " ".join(args.command)[:200],
    }])
    print(f"[bench] {args.stack}/{args.step}: {(ended - started).total_seconds():.1f}s (exit {proc.returncode})")
    return proc.returncode


def _cmd_record(args: argparse.Namespace) -> int:
    started, ended = parse_iso(args.started_at), parse_iso(args.ended_at)
    append_rows(args.log, [{
        "stack": args.stack, "phase": args.log, "step": args.step,
        "run_number": args.run_number, "run_type": args.run_type,
        "started_at": iso(started), "ended_at": iso(ended),
        "duration_sec": round((ended - started).total_seconds(), 2),
        "rows_processed": args.rows, "source": args.source,
        "status": args.status, "notes": args.notes,
    }])
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Append timings to benchmarks/*.csv")
    sub = parser.add_subparsers(dest="cmd", required=True)

    def common(p: argparse.ArgumentParser) -> None:
        p.add_argument("--log", choices=LOG_FILES, required=True)
        p.add_argument("--stack", required=True, choices=["shared", "airflow_dbt", "fabric", "databricks", "powerbi"])
        p.add_argument("--step", required=True)
        p.add_argument("--run-number", default="")
        p.add_argument("--run-type", default="")
        p.add_argument("--notes", default="")

    run_p = sub.add_parser("run", help="time a command")
    common(run_p)
    run_p.add_argument("command", nargs=argparse.REMAINDER)

    rec_p = sub.add_parser("record", help="record a known interval")
    common(rec_p)
    rec_p.add_argument("--started-at", required=True)
    rec_p.add_argument("--ended-at", required=True)
    rec_p.add_argument("--rows", default="")
    rec_p.add_argument("--source", default="wallclock")
    rec_p.add_argument("--status", default="success")

    args = parser.parse_args(argv)
    if args.cmd == "run":
        if args.command and args.command[0] == "--":
            args.command = args.command[1:]
        return _cmd_run(args)
    return _cmd_record(args)


if __name__ == "__main__":
    sys.exit(main())
