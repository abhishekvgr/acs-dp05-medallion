"""
Run the dp05_medallion Databricks job N times and log per-task timings.

    python benchmarks/collectors/databricks_collector.py --runs 3 [--profile DEFAULT]

Databricks reports three durations per task; we keep all of them because the
split is the whole story for a dataset this small:
    queue_duration      waiting for capacity
    setup_duration      serverless compute + environment start (the "cold" cost)
    execution_duration  your code actually running
duration_sec is start_time -> end_time for the task (what a user waits for).
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from bench import append_rows, iso  # noqa: E402

JOB_NAME_SUFFIX = "dp05_medallion"


def cli(*args: str, profile: str) -> dict:
    out = subprocess.run(
        ["databricks", *args, "--profile", profile, "-o", "json"],
        check=True, capture_output=True, text=True,
    ).stdout
    return json.loads(out) if out.strip() else {}


def find_job_id(profile: str) -> int:
    jobs = cli("jobs", "list", profile=profile)
    jobs = jobs if isinstance(jobs, list) else jobs.get("jobs", [])
    matches = [j for j in jobs if j["settings"]["name"].endswith(JOB_NAME_SUFFIX)]
    if not matches:
        sys.exit("dp05_medallion job not found; run `databricks bundle deploy` first")
    return matches[0]["job_id"]


def ms_to_dt(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def rows_for_run(run: dict, run_number: int, run_type: str) -> list[dict]:
    rows = []
    for t in run.get("tasks", []):
        if not t.get("start_time") or not t.get("end_time"):
            continue
        start, end = ms_to_dt(t["start_time"]), ms_to_dt(t["end_time"])
        state = t.get("state", {})
        rows.append({
            "stack": "databricks", "phase": "run", "step": t["task_key"],
            "run_number": run_number, "run_type": run_type,
            "started_at": iso(start), "ended_at": iso(end),
            "duration_sec": round((end - start).total_seconds(), 2),
            "source": "platform_api",
            "status": (state.get("result_state") or state.get("life_cycle_state", "")).lower(),
            "notes": (f"run_id={run['run_id']}; queue_s={t.get('queue_duration', 0) / 1000:.1f}; "
                      f"setup_s={t.get('setup_duration', 0) / 1000:.1f}; "
                      f"exec_s={t.get('execution_duration', 0) / 1000:.1f}"),
        })
    start, end = ms_to_dt(run["start_time"]), ms_to_dt(run["end_time"])
    rows.append({
        "stack": "databricks", "phase": "run", "step": "end_to_end",
        "run_number": run_number, "run_type": run_type,
        "started_at": iso(start), "ended_at": iso(end),
        "duration_sec": round((end - start).total_seconds(), 2),
        "source": "platform_api",
        "status": run["state"].get("result_state", "").lower(),
        "notes": f"run_id={run['run_id']}",
    })
    return rows


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--profile", default="DEFAULT")
    parser.add_argument("--first-run-number", type=int, default=1)
    parser.add_argument("--no-log", action="store_true", help="smoke test: don't write run_log.csv")
    args = parser.parse_args()

    job_id = find_job_id(args.profile)
    for i in range(args.runs):
        n = args.first_run_number + i
        run_type = "cold" if i == 0 else "warm"
        run_id = cli("jobs", "run-now", str(job_id), "--no-wait", profile=args.profile)["run_id"]
        while True:
            run = cli("jobs", "get-run", str(run_id), profile=args.profile)
            if run["state"]["life_cycle_state"] in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
                break
            time.sleep(10)
        rows = rows_for_run(run, n, run_type)
        if not args.no_log:
            append_rows("run", rows)
        e2e = rows[-1]
        print(f"run {n} ({run_type}) {e2e['status']}: {e2e['duration_sec']}s  "
              + "  ".join(f"{r['step']}={r['duration_sec']}s" for r in rows[:-1]))
        if e2e["status"] != "success":
            print(json.dumps([{k: t.get(k) for k in ("task_key", "state", "run_page_url")} for t in run["tasks"]], indent=1))
            sys.exit(1)


if __name__ == "__main__":
    main()
