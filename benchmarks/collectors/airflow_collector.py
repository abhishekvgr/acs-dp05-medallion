"""
Trigger the dp05_medallion DAG N times (sequentially) and log per-task
durations from Airflow's REST API into benchmarks/run_log.csv.

    python benchmarks/collectors/airflow_collector.py --runs 3

Run 1 is labelled "cold" (first run after the stack/warehouse was reset),
later runs "warm". Mapped tasks (load_bronze[0..2]) are rolled up into one
"bronze" step using first start -> last end, because that's the wall time the
layer actually took, not the sum of parallel tasks.
"""

from __future__ import annotations

import argparse
import sys
import time
from collections import defaultdict
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from bench import append_rows, iso, parse_iso  # noqa: E402

DAG_ID = "dp05_medallion"

# Airflow task -> medallion step name shared with the other stacks.
STEP_OF_TASK = {
    "validate_source_files": "validate",
    "load_bronze": "bronze",
    "dbt_seed": "silver",          # seeds are silver reference tables
    "dbt_build_silver": "silver",
    "dbt_build_gold": "gold",
    "export_gold": "export",
}


class Airflow:
    def __init__(self, base_url: str, user: str, password: str):
        self.base = base_url.rstrip("/")
        token = requests.post(
            f"{self.base}/auth/token", json={"username": user, "password": password}, timeout=30
        ).json()["access_token"]
        self.session = requests.Session()
        self.session.headers["Authorization"] = f"Bearer {token}"

    def get(self, path: str, **params):
        resp = self.session.get(f"{self.base}/api/v2{path}", params=params, timeout=30)
        resp.raise_for_status()
        return resp.json()

    def trigger(self) -> str:
        resp = self.session.post(
            f"{self.base}/api/v2/dags/{DAG_ID}/dagRuns",
            json={"logical_date": None, "note": "benchmark run"},
            timeout=30,
        )
        resp.raise_for_status()
        return resp.json()["dag_run_id"]

    def wait(self, run_id: str, timeout_s: int = 900) -> dict:
        deadline = time.time() + timeout_s
        while time.time() < deadline:
            run = self.get(f"/dags/{DAG_ID}/dagRuns/{run_id}")
            if run["state"] in ("success", "failed"):
                return run
            time.sleep(3)
        raise TimeoutError(run_id)


def collect_run(af: Airflow, run_id: str, run_number: int, run_type: str) -> list[dict]:
    run = af.get(f"/dags/{DAG_ID}/dagRuns/{run_id}")
    tis = af.get(f"/dags/{DAG_ID}/dagRuns/{run_id}/taskInstances", limit=100)["task_instances"]

    # Roll task instances up to medallion steps.
    windows: dict[str, list] = defaultdict(list)
    states: dict[str, set] = defaultdict(set)
    for ti in tis:
        step = STEP_OF_TASK.get(ti["task_id"], ti["task_id"])
        if ti.get("start_date") and ti.get("end_date"):
            windows[step].append((parse_iso(ti["start_date"]), parse_iso(ti["end_date"])))
        states[step].add(ti["state"])

    rows = []
    for step, spans in windows.items():
        start, end = min(s for s, _ in spans), max(e for _, e in spans)
        rows.append({
            "stack": "airflow_dbt", "phase": "run", "step": step,
            "run_number": run_number, "run_type": run_type,
            "started_at": iso(start), "ended_at": iso(end),
            "duration_sec": round((end - start).total_seconds(), 2),
            "source": "platform_api",
            "status": "success" if states[step] == {"success"} else ",".join(sorted(states[step])),
            "notes": f"dag_run_id={run_id}; tasks={len(spans)}",
        })

    # End-to-end: DAG run start -> end. Includes scheduler latency between
    # tasks, which is a real cost of the orchestrator and worth showing.
    start, end = parse_iso(run["start_date"]), parse_iso(run["end_date"])
    rows.append({
        "stack": "airflow_dbt", "phase": "run", "step": "end_to_end",
        "run_number": run_number, "run_type": run_type,
        "started_at": iso(start), "ended_at": iso(end),
        "duration_sec": round((end - start).total_seconds(), 2),
        "source": "platform_api", "status": run["state"], "notes": f"dag_run_id={run_id}",
    })
    return rows


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://localhost:8080")
    parser.add_argument("--user", default="admin")
    parser.add_argument("--password", default="admin")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--first-run-number", type=int, default=1)
    parser.add_argument("--first-is-cold", action="store_true", default=True)
    args = parser.parse_args()

    af = Airflow(args.base_url, args.user, args.password)
    for i in range(args.runs):
        n = args.first_run_number + i
        run_type = "cold" if (i == 0 and args.first_is_cold) else "warm"
        run_id = af.trigger()
        run = af.wait(run_id)
        rows = collect_run(af, run_id, n, run_type)
        append_rows("run", rows)
        e2e = next(r for r in rows if r["step"] == "end_to_end")
        print(f"run {n} ({run_type}) {run['state']}: {e2e['duration_sec']}s  "
              + "  ".join(f"{r['step']}={r['duration_sec']}s" for r in rows if r["step"] != "end_to_end"))
        if run["state"] != "success":
            sys.exit(f"DAG run {run_id} failed; see Airflow UI")


if __name__ == "__main__":
    main()
