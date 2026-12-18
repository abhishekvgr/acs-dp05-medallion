"""
Compare a stack's Gold export against the reference (or any other stack).

    python scripts/compare_gold_outputs.py tests/expected_gold databricks/output/gold
    python scripts/compare_gold_outputs.py tests/expected_gold fabric/output/gold --log

Each directory holds one <table>.csv per Gold table (header row, any order).
Rows are matched on the contract keys; decimals may differ by at most the
contract tolerance (floating-point rounding at the 4th decimal between engines),
everything else must match exactly. Booleans are normalised (t/true/True/1).

With --log the per-table result is appended to benchmarks/run_log.csv as a
"parity" step so it shows up on the Power BI benchmark page.
"""

from __future__ import annotations

import argparse
import csv
import sys
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "benchmarks"))

TRUE, FALSE = {"t", "true", "1"}, {"f", "false", "0"}


def normalise(value: str, col_type: str):
    if value is None or value == "" or value.lower() in ("null", "none", "nan"):
        return None
    if col_type == "boolean":
        v = value.strip().lower()
        return True if v in TRUE else False if v in FALSE else value
    if col_type.startswith("decimal") or col_type in ("smallint", "int", "bigint"):
        try:
            return Decimal(value)
        except InvalidOperation:
            return value
    return value


def load(path: Path, spec: dict) -> dict:
    types = {c["name"]: c["type"] for c in spec["columns"]}
    with open(path, newline="") as fh:
        reader = csv.DictReader(fh)
        missing = set(types) - set(reader.fieldnames or [])
        if missing:
            raise ValueError(f"{path.name}: missing columns {sorted(missing)}")
        rows = {}
        for raw in reader:
            row = {c: normalise(raw[c], t) for c, t in types.items()}
            rows[tuple(str(row[k]) for k in spec["keys"])] = row
        return rows


def compare_table(name: str, spec: dict, left: Path, right: Path, tol: Decimal) -> list[str]:
    a, b = load(left / f"{name}.csv", spec), load(right / f"{name}.csv", spec)
    problems = []
    for key in sorted(set(a) ^ set(b)):
        problems.append(f"key {key} only in {'left' if key in a else 'right'}")
    for key in sorted(set(a) & set(b)):
        for col in spec["columns"]:
            c, va, vb = col["name"], a[key][col["name"]], b[key][col["name"]]
            if va == vb:
                continue
            if isinstance(va, Decimal) and isinstance(vb, Decimal) and abs(va - vb) <= tol:
                continue
            problems.append(f"key {key} col {c}: {va!r} != {vb!r}")
    return problems


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("left", type=Path, help="reference export dir")
    parser.add_argument("right", type=Path, help="export dir to check")
    parser.add_argument("--contract", type=Path, default=REPO / "contracts" / "gold_contract.yml")
    parser.add_argument("--log", action="store_true", help="append parity results to benchmarks/run_log.csv")
    parser.add_argument("--stack", default=None, help="stack name for --log (default: inferred from path)")
    args = parser.parse_args()

    contract = yaml.safe_load(args.contract.read_text())
    tol = Decimal(str(contract["tolerance"]))
    failed, log_rows = 0, []
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    stack = args.stack or next((p for p in args.right.parts if p in ("airflow_dbt", "fabric", "databricks")), "unknown")

    for name, spec in contract["tables"].items():
        try:
            problems = compare_table(name, spec, args.left, args.right, tol)
        except FileNotFoundError as exc:
            problems = [f"missing file: {exc.filename}"]
        status = "PASS" if not problems else "FAIL"
        failed += bool(problems)
        print(f"{status}  {name}" + (f"  ({len(problems)} differences)" if problems else ""))
        for p in problems[:10]:
            print(f"       {p}")
        log_rows.append({
            "stack": stack, "phase": "run", "step": "gold_parity", "started_at": now, "ended_at": now,
            "source": "compare_gold_outputs", "status": status.lower(),
            "notes": f"{name}: {len(problems)} differences vs {args.left.name}",
        })

    if args.log:
        from bench import append_rows
        append_rows("run", log_rows)
    print(f"\n{len(contract['tables']) - failed}/{len(contract['tables'])} gold tables match")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
