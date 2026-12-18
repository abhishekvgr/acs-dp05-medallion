"""
Roll benchmarks/{build,deploy,run}_log.csv up into benchmark_summary.csv.

One row per (stack, phase, step):
    n, min_sec, median_sec, max_sec       over measured runs (run phase: runs 1..N only;
                                          the one-off "first_deploy" run is reported separately)
    cold_sec, warm_median_sec             run phase only
    cold_overhead_sec                     cold - warm median: what a cold start costs you
Plus one "total" row per stack for build and deploy, and the parity pass count.

    python benchmarks/summarize.py
"""

from __future__ import annotations

import csv
import statistics
from collections import defaultdict
from pathlib import Path

BENCH = Path(__file__).resolve().parent
OUT = BENCH / "benchmark_summary.csv"
FIELDS = ["stack", "phase", "step", "n", "min_sec", "median_sec", "max_sec",
          "cold_sec", "warm_median_sec", "cold_overhead_sec", "first_deploy_sec", "notes"]
STEP_ORDER = ["setup", "validate", "bronze", "silver", "gold", "export", "end_to_end"]


def read(name: str) -> list[dict]:
    path = BENCH / f"{name}_log.csv"
    return list(csv.DictReader(open(path))) if path.exists() else []


def r2(x):
    return "" if x is None else round(x, 2)


def main() -> None:
    out = []

    # --- run phase ---------------------------------------------------------
    runs = [r for r in read("run") if r["step"] != "gold_parity" and r["duration_sec"]]
    groups = defaultdict(list)
    for r in runs:
        groups[(r["stack"], r["step"])].append(r)
    for (stack, step), rows in sorted(groups.items(), key=lambda kv: (kv[0][0], STEP_ORDER.index(kv[0][1]) if kv[0][1] in STEP_ORDER else 99)):
        measured = [r for r in rows if r["run_type"] in ("cold", "warm") and r["status"] == "success"]
        secs = [float(r["duration_sec"]) for r in measured]
        cold = [float(r["duration_sec"]) for r in measured if r["run_type"] == "cold"]
        warm = [float(r["duration_sec"]) for r in measured if r["run_type"] == "warm"]
        first = [float(r["duration_sec"]) for r in rows if r["run_type"] == "first_deploy"]
        warm_med = statistics.median(warm) if warm else None
        out.append({
            "stack": stack, "phase": "run", "step": step, "n": len(secs),
            "min_sec": r2(min(secs)) if secs else "", "median_sec": r2(statistics.median(secs)) if secs else "",
            "max_sec": r2(max(secs)) if secs else "",
            "cold_sec": r2(cold[0]) if cold else "", "warm_median_sec": r2(warm_med),
            "cold_overhead_sec": r2(cold[0] - warm_med) if cold and warm_med is not None else "",
            "first_deploy_sec": r2(first[0]) if first else "",
        })

    parity = defaultdict(lambda: [0, 0])
    for r in read("run"):
        if r["step"] == "gold_parity":
            parity[r["stack"]][1] += 1
            parity[r["stack"]][0] += r["status"] == "pass"
    for stack, (ok, total) in sorted(parity.items()):
        # A stack can be compared more than once; report the latest full pass.
        out.append({"stack": stack, "phase": "run", "step": "gold_parity", "n": total,
                    "notes": f"{ok}/{total} table comparisons passed vs tests/expected_gold"})

    # --- build / deploy totals ---------------------------------------------
    for phase in ("build", "deploy"):
        per_stack = defaultdict(list)
        for r in read(phase):
            # Deploy totals = first successful run of each step. Failed attempts and
            # idempotent re-runs stay in the log (and the report) but not the total.
            if r["duration_sec"] and (phase == "build" or (r["status"] == "success" and r["run_type"] == "cold")):
                per_stack[r["stack"]].append(r)
                out.append({"stack": r["stack"], "phase": phase, "step": r["step"], "n": 1,
                            "min_sec": r["duration_sec"], "median_sec": r["duration_sec"],
                            "max_sec": r["duration_sec"], "notes": r["notes"]})
        for stack, rows in per_stack.items():
            total = sum(float(r["duration_sec"]) for r in rows)
            out.append({"stack": stack, "phase": phase, "step": "total", "n": len(rows),
                        "min_sec": r2(total), "median_sec": r2(total), "max_sec": r2(total),
                        "notes": f"{total / 60:.1f} min across {len(rows)} steps"})

    with open(OUT, "w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(out)
    print(f"wrote {len(out)} rows -> {OUT.name}")


if __name__ == "__main__":
    main()
