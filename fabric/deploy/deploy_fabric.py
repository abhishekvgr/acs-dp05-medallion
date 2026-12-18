"""
Provision and deploy the DP05 medallion into a Microsoft Fabric workspace.

    fab auth login
    python fabric/deploy/deploy_fabric.py --capacity <capacity-name>

Steps (each one is timed into benchmarks/deploy_log.csv):
    1. workspace       ws_acs_dp05 on the given capacity
    2. lakehouses      lh_dp05_bronze / _silver / _gold
    3. upload_files    workbooks -> bronze Files/raw, parser -> Files/code,
                       measure catalog -> Files/reference, contract -> gold Files/contracts
    4. notebooks       render Git-format notebooks with real IDs, `fab import`
    5. pipeline        render + import pl_dp05_medallion

Everything goes through the Fabric CLI, so auth is whatever `fab auth login`
set up (user, service principal or managed identity). Re-running is safe:
existing items are reused and imports are forced (-f).

Why render instead of importing the files as-is? Notebook metadata pins the
default lakehouse by GUID, and the pipeline references notebooks by GUID.
Those only exist after steps 1-2, so the committed files carry {{PLACEHOLDERS}}.
"""

from __future__ import annotations

import argparse
import json
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

FABRIC_DIR = Path(__file__).resolve().parents[1]
REPO = FABRIC_DIR.parent
BUILD_DIR = FABRIC_DIR / "output" / "build"
sys.path.insert(0, str(REPO / "benchmarks"))
from bench import append_rows, iso, utc_now  # noqa: E402

FAB = str(REPO / ".venv" / "bin" / "fab") if (REPO / ".venv" / "bin" / "fab").exists() else "fab"
LAKEHOUSES = ["lh_dp05_bronze", "lh_dp05_silver", "lh_dp05_gold"]
NOTEBOOKS = ["nb_01_bronze_ingest", "nb_02_silver_model", "nb_03_gold_analytics", "nb_04_export_gold"]
PIPELINE = "pl_dp05_medallion"


def fab(*args: str, check: bool = True) -> str:
    proc = subprocess.run([FAB, *args], capture_output=True, text=True)
    if check and proc.returncode != 0:
        raise RuntimeError(f"fab {' '.join(args)} failed:\n{proc.stdout}\n{proc.stderr}")
    return proc.stdout.strip()


def fab_import(path: str, folder: Path, *extra: str) -> None:
    """`fab import` with a retry for Fabric's eventual consistency.

    After a failed or deleted import, the display name stays reserved for a
    minute or two (ItemDisplayNameNotAvailableYet). Wait it out rather than fail.
    """
    for attempt in range(12):
        try:
            fab("import", path, "-i", str(folder), "-f", *extra)
            return
        except RuntimeError as exc:
            if "ItemDisplayNameNotAvailableYet" not in str(exc) or attempt == 11:
                raise
            time.sleep(15)


def exists(path: str) -> bool:
    return fab("exists", path, check=False).strip().lower().endswith("true")


def item_id(path: str) -> str:
    return fab("get", path, "-q", "id").strip().strip('"')


class Step:
    """Context manager that times a deploy step into deploy_log.csv."""

    def __init__(self, name: str, notes: str = ""):
        self.name, self.notes = name, notes

    def __enter__(self):
        self.start = utc_now()
        print(f"-> {self.name} ...", flush=True)
        return self

    def __exit__(self, exc_type, exc, tb):
        end = utc_now()
        secs = round((end - self.start).total_seconds(), 2)
        append_rows("deploy", [{
            "stack": "fabric", "phase": "deploy", "step": self.name, "run_type": "cold",
            "started_at": iso(self.start), "ended_at": iso(end), "duration_sec": secs,
            "source": "wallclock", "status": "failed" if exc else "success", "notes": self.notes,
        }])
        print(f"   {self.name}: {secs}s{' FAILED' if exc else ''}")
        return False


def render(src_dir: Path, ids: dict) -> Path:
    """Copy an item folder to output/build with {{PLACEHOLDERS}} replaced."""
    dst = BUILD_DIR / src_dir.name
    if dst.exists():
        shutil.rmtree(dst)
    shutil.copytree(src_dir, dst)
    for f in dst.rglob("*"):
        if f.is_file() and f.suffix in (".py", ".json"):
            text = f.read_text()
            for key, value in ids.items():
                text = text.replace("{{%s}}" % key, value)
            leftover = re.findall(r"\{\{[A-Z0-9_]+\}\}", text)
            if leftover:
                raise ValueError(f"{f}: unresolved placeholders {leftover}")
            f.write_text(text)
    return dst


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--capacity", required=True, help="Fabric capacity name (fab ls .capacities)")
    parser.add_argument("--workspace", default="ws_acs_dp05")
    args = parser.parse_args()

    ws = f"{args.workspace}.Workspace"
    ids: dict[str, str] = {}

    with Step("create_workspace", f"capacity={args.capacity}"):
        if not exists(ws):
            fab("mkdir", ws, "-P", f"capacityName={args.capacity}")
        ids["WORKSPACE_ID"] = item_id(ws)

    with Step("create_lakehouses", ", ".join(LAKEHOUSES)):
        for lh in LAKEHOUSES:
            path = f"{ws}/{lh}.Lakehouse"
            if not exists(path):
                fab("mkdir", path)
            ids[f"{lh.upper()}_ID"] = item_id(path)

    with Step("upload_files", "workbooks, parser, measure catalog, gold contract"):
        bronze_files = f"{ws}/lh_dp05_bronze.Lakehouse/Files"
        gold_files = f"{ws}/lh_dp05_gold.Lakehouse/Files"
        uploads = [
            *[(p, f"{bronze_files}/raw") for p in sorted((REPO / "source" / "raw").glob("*.xlsx"))],
            (FABRIC_DIR / "code" / "dp05_excel_parser.py", f"{bronze_files}/code"),
            *[(p, f"{bronze_files}/reference") for p in sorted((REPO / "source" / "reference").glob("*.csv"))],
            (REPO / "contracts" / "gold_contract.yml", f"{gold_files}/contracts"),
        ]
        for folder in sorted({dest for _, dest in uploads}):
            if not exists(folder):
                fab("mkdir", folder)
        for local, dest in uploads:
            fab("cp", str(local), f"{dest}/{local.name}", "-f")

    with Step("import_notebooks", f"{len(NOTEBOOKS)} notebooks"):
        for nb in NOTEBOOKS:
            built = render(FABRIC_DIR / f"{nb}.Notebook", ids)
            # Git-format .py source; without --format the CLI expects .ipynb JSON.
            fab_import(f"{ws}/{nb}.Notebook", built, "--format", ".py")
            ids[f"{nb.upper()}_ID"] = item_id(f"{ws}/{nb}.Notebook")

    with Step("import_pipeline", PIPELINE):
        built = render(FABRIC_DIR / f"{PIPELINE}.DataPipeline", ids)
        fab_import(f"{ws}/{PIPELINE}.DataPipeline", built)
        ids[f"{PIPELINE.upper()}_ID"] = item_id(f"{ws}/{PIPELINE}.DataPipeline")

    (BUILD_DIR / "deployed_ids.json").write_text(json.dumps(ids, indent=2))
    print(json.dumps(ids, indent=2))


if __name__ == "__main__":
    main()
