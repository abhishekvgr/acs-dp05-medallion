"""
Run the Fabric pipeline N times and log per-activity durations.

    python benchmarks/collectors/fabric_collector.py --runs 3

Uses the Fabric job scheduler API for the run itself and the pipeline
"queryactivityruns" API for per-notebook timings. Each notebook activity's
duration includes Spark session acquisition. On a starter pool that's the
dominant cost for a dataset this small, and it's exactly what we want to
measure.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from datetime import timedelta
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "benchmarks"))
from bench import append_rows, iso, parse_iso  # noqa: E402

FAB = str(REPO / ".venv" / "bin" / "fab")
IDS_FILE = REPO / "fabric" / "output" / "build" / "deployed_ids.json"


def fab_api(endpoint: str, method: str = "get", body: dict | None = None) -> dict:
    args = [FAB, "api", "-X", method, endpoint, "--output_format", "json"]
    if body is not None:
        args += ["-i", json.dumps(body)]
    proc = subprocess.run(args, capture_output=True, text=True, check=True)
    payload = json.loads(proc.stdout)
    # fab wraps responses as {"status": ..., "result": {"data": [{"status_code", "text"}]}}
    data = payload.get("result", {}).get("data", [{}])[0]
    text = data.get("text", {})
    return {"status_code": data.get("status_code"), "headers": data.get("headers", {}),
            "body": json.loads(text) if isinstance(text, str) and text.strip().startswith(("{", "[")) else text}


def latest_job_id(ws_id: str, pl_id: str) -> str:
    jobs = fab_api(f"workspaces/{ws_id}/items/{pl_id}/jobs/instances")["body"]["value"]
    return max(jobs, key=lambda j: j["startTimeUtc"] or "")["id"]


def start_pipeline(ws_id: str, pl_id: str) -> str:
    """Start a run and return its job instance id.

    The API answers 202 with the instance URL in a Location header, but
    `fab api` drops headers unless asked. Runs here are strictly sequential,
    so the newest instance after the POST is ours.
    """
    before = latest_job_id(ws_id, pl_id) if fab_api(f"workspaces/{ws_id}/items/{pl_id}/jobs/instances")["body"]["value"] else None
    resp = fab_api(f"workspaces/{ws_id}/items/{pl_id}/jobs/instances?jobType=Pipeline", "post", {})
    if resp["status_code"] != 202:
        raise RuntimeError(f"Pipeline start failed: {resp}")
    for _ in range(12):
        job_id = latest_job_id(ws_id, pl_id)
        if job_id != before:
            return job_id
        time.sleep(5)
    raise RuntimeError("Started pipeline but no new job instance appeared")


def wait_job(ws_id: str, pl_id: str, job_id: str, timeout_s: int = 3600) -> dict:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        job = fab_api(f"workspaces/{ws_id}/items/{pl_id}/jobs/instances/{job_id}")["body"]
        if job.get("status") in ("Completed", "Failed", "Cancelled", "Deduped"):
            return job
        time.sleep(10)
    raise TimeoutError(job_id)


def activity_runs(ws_id: str, job_id: str, job: dict) -> list[dict]:
    start = parse_iso(job["startTimeUtc"]) - timedelta(minutes=5)
    end = parse_iso(job["endTimeUtc"]) + timedelta(minutes=5)
    body = {"filters": [], "orderBy": [{"orderBy": "ActivityRunStart", "order": "ASC"}],
            "lastUpdatedAfter": iso(start), "lastUpdatedBefore": iso(end)}
    resp = fab_api(f"workspaces/{ws_id}/datapipelines/pipelineruns/{job_id}/queryactivityruns", "post", body)
    b = resp["body"]
    return b.get("value", b) if isinstance(b, dict) else b


def collect(ids: dict, run_number: int, run_type: str, log: bool, attach: str | None = None) -> dict:
    ws_id, pl_id = ids["WORKSPACE_ID"], ids["PL_DP05_MEDALLION_ID"]
    job_id = attach or start_pipeline(ws_id, pl_id)
    job = wait_job(ws_id, pl_id, job_id)
    rows = []
    for act in activity_runs(ws_id, job_id, job):
        if not act.get("activityRunStart") or not act.get("activityRunEnd"):
            continue
        s, e = parse_iso(act["activityRunStart"]), parse_iso(act["activityRunEnd"])
        rows.append({
            "stack": "fabric", "phase": "run", "step": act["activityName"],
            "run_number": run_number, "run_type": run_type,
            "started_at": iso(s), "ended_at": iso(e),
            "duration_sec": round((e - s).total_seconds(), 2),
            "source": "platform_api",
            "status": {"succeeded": "success"}.get(str(act.get("status", "")).lower(), str(act.get("status", "")).lower()),
            "notes": f"job_instance_id={job_id}",
        })
    s, e = parse_iso(job["startTimeUtc"]), parse_iso(job["endTimeUtc"])
    rows.append({
        "stack": "fabric", "phase": "run", "step": "end_to_end",
        "run_number": run_number, "run_type": run_type,
        "started_at": iso(s), "ended_at": iso(e),
        "duration_sec": round((e - s).total_seconds(), 2),
        "source": "platform_api",
        "status": "success" if job["status"] == "Completed" else job["status"].lower(),
        "notes": f"job_instance_id={job_id}" + (f"; failure={job.get('failureReason')}" if job.get("failureReason") else ""),
    })
    if log:
        append_rows("run", rows)
    print(f"run {run_number} ({run_type}) {rows[-1]['status']}: {rows[-1]['duration_sec']}s  "
          + "  ".join(f"{r['step']}={r['duration_sec']}s" for r in rows[:-1]))
    if rows[-1]["status"] != "success":
        print(json.dumps(job, indent=1))
    return rows[-1]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--first-run-number", type=int, default=1)
    parser.add_argument("--first-run-type", default="cold")
    parser.add_argument("--no-log", action="store_true")
    parser.add_argument("--attach", help="job instance id of a run already in progress (first run only)")
    args = parser.parse_args()

    ids = json.loads(IDS_FILE.read_text())
    for i in range(args.runs):
        result = collect(ids, args.first_run_number + i, args.first_run_type if i == 0 else "warm",
                         not args.no_log, attach=args.attach if i == 0 else None)
        if result["status"] != "success":
            sys.exit(1)


if __name__ == "__main__":
    main()
