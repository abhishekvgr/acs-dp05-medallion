"""
Publish benchmarks, then deploy the Power BI semantic model + report to Fabric.

    python powerbi/deploy_powerbi.py            # full deploy
    python powerbi/deploy_powerbi.py --benchmarks-only

Steps (timed into benchmarks/deploy_log.csv as stack=powerbi):
    1. publish_benchmarks  summarize -> upload benchmarks/*.csv to lh_dp05_gold Files/benchmarks
                           -> import + run nb_05_load_benchmarks (ops_* tables)
    2. import_semantic_model  TMDL with the gold SQL endpoint filled in
    3. import_report          PBIR, rebound from byPath to the deployed model (byConnection)
    4. refresh_and_verify     frame the Direct Lake model, then run DAX spot checks
"""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent
sys.path.insert(0, str(REPO / "benchmarks"))
sys.path.insert(0, str(REPO / "fabric" / "deploy"))
from bench import append_rows, iso, utc_now  # noqa: E402
from deploy_fabric import fab, fab_import, item_id, exists, render  # noqa: E402

NAME = "ACS_DP05_Insights"
WS = "ws_acs_dp05.Workspace"
IDS = REPO / "fabric" / "output" / "build" / "deployed_ids.json"
BUILD = REPO / "fabric" / "output" / "build"


class Step:
    def __init__(self, name: str, notes: str = ""):
        self.name, self.notes = name, notes

    def __enter__(self):
        self.start = utc_now()
        print(f"-> {self.name} ...", flush=True)

    def __exit__(self, exc_type, exc, tb):
        end = utc_now()
        secs = round((end - self.start).total_seconds(), 2)
        append_rows("deploy", [{"stack": "powerbi", "phase": "deploy", "step": self.name, "run_type": "cold",
                                "started_at": iso(self.start), "ended_at": iso(end), "duration_sec": secs,
                                "source": "wallclock", "status": "failed" if exc else "success", "notes": self.notes}])
        print(f"   {self.name}: {secs}s{' FAILED' if exc else ''}")
        return False


def api(endpoint: str, method: str = "get", body: dict | None = None, audience: str = "fabric") -> dict:
    args = ["api", "-X", method, endpoint, "-A", audience, "--output_format", "json"]
    if body is not None:
        args += ["-i", json.dumps(body)]
    data = json.loads(fab(*args))["result"]["data"][0]
    return {"status_code": data.get("status_code"), "body": data.get("text")}


def publish_benchmarks(ids: dict) -> None:
    subprocess.run([sys.executable, str(REPO / "benchmarks" / "summarize.py")], check=True)
    dest = f"{WS}/lh_dp05_gold.Lakehouse/Files/benchmarks"
    if not exists(dest):
        fab("mkdir", dest)
    for f in ["run_log.csv", "build_log.csv", "deploy_log.csv", "benchmark_summary.csv", "tool_scorecard.csv"]:
        fab("cp", str(REPO / "benchmarks" / f), f"{dest}/{f}", "-f")
    built = render(REPO / "fabric" / "nb_05_load_benchmarks.Notebook", ids)
    fab_import(f"{WS}/nb_05_load_benchmarks.Notebook", built, "--format", ".py")
    fab("job", "run", f"{WS}/nb_05_load_benchmarks.Notebook", "--timeout", "1200")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--benchmarks-only", action="store_true")
    parser.add_argument("--skip-benchmarks", action="store_true", help="model + report only")
    args = parser.parse_args()
    ids = json.loads(IDS.read_text())

    if not args.skip_benchmarks:
        with Step("publish_benchmarks", "upload CSVs + run nb_05_load_benchmarks"):
            publish_benchmarks(ids)
    if args.benchmarks_only:
        return

    lh = api(f"workspaces/{ids['WORKSPACE_ID']}/lakehouses/{ids['LH_DP05_GOLD_ID']}")["body"]
    sql = lh["properties"]["sqlEndpointProperties"]
    ids["GOLD_SQL_ENDPOINT"], ids["GOLD_SQL_ENDPOINT_ID"] = sql["connectionString"], sql["id"]

    with Step("import_semantic_model", "Direct Lake over lh_dp05_gold"):
        model = render(HERE / f"{NAME}.SemanticModel", ids)
        # TMDL files aren't .py/.json, so render() skips them; resolve here.
        for f in model.rglob("*.tmdl"):
            text = f.read_text()
            for k in ("GOLD_SQL_ENDPOINT_ID", "GOLD_SQL_ENDPOINT"):
                text = text.replace("{{%s}}" % k, ids[k])
            f.write_text(text)
        fab_import(f"{WS}/{NAME}.SemanticModel", model)
        ids["SEMANTIC_MODEL_ID"] = item_id(f"{WS}/{NAME}.SemanticModel")

    with Step("import_report", "6 pages"):
        report = BUILD / f"{NAME}.Report"
        if report.exists():
            shutil.rmtree(report)
        shutil.copytree(HERE / f"{NAME}.Report", report)
        # Desktop uses byPath (local .pbip); the service needs a byConnection to the model id.
        (report / "definition.pbir").write_text(json.dumps({
            "version": "4.0",
            "datasetReference": {"byConnection": {
                "connectionString": None,
                "pbiServiceModelId": None,
                "pbiModelVirtualServerName": "sobe_wowvirtualserver",
                "pbiModelDatabaseName": ids["SEMANTIC_MODEL_ID"],
                "name": "EntityDataSource",
                "connectionType": "pbiServiceXmlaStyleLive",
            }},
        }, indent=2))
        fab_import(f"{WS}/{NAME}.Report", report)
        ids["REPORT_ID"] = item_id(f"{WS}/{NAME}.Report")

    with Step("refresh_and_verify", "Direct Lake reframe + DAX spot checks"):
        ws_id, ds = ids["WORKSPACE_ID"], ids["SEMANTIC_MODEL_ID"]
        # A model created through the API has no bound credentials, so Direct Lake
        # can't read the Delta tables ("cannot access the source Delta table").
        # Taking it over binds it to the deploying identity.
        api(f"groups/{ws_id}/datasets/{ds}/Default.TakeOver", "post", {}, audience="powerbi")
        api(f"groups/{ws_id}/datasets/{ds}/refreshes", "post", {"type": "full"}, audience="powerbi")
        import time
        for _ in range(60):
            hist = api(f"groups/{ws_id}/datasets/{ds}/refreshes?$top=1", audience="powerbi")["body"]["value"][0]
            if hist["status"] != "Unknown":
                break
            time.sleep(5)
        if hist["status"] != "Completed":
            raise RuntimeError(f"refresh {hist['status']}: {hist.get('serviceExceptionJson')}")
        checks = api(f"groups/{ws_id}/datasets/{ds}/executeQueries", "post", {
            "queries": [{"query": "EVALUATE ROW(\"pphu\", [Persons per Housing Unit], \"pop\", [Total Population], "
                                  "\"year\", [Latest Year], \"runs\", COUNTROWS(ops_benchmark_runs))"}],
            "serializerSettings": {"includeNulls": True}}, audience="powerbi")["body"]
        row = checks["results"][0]["tables"][0]["rows"][0]
        print("   DAX check:", row)
        assert abs(row["[pphu]"] - 2.3058) < 1e-4 and row["[pop]"] == 341784859 and row["[year]"] == 2025, row

    (BUILD / "deployed_ids.json").write_text(json.dumps(ids, indent=2))
    print(f"Report: https://app.fabric.microsoft.com/groups/{ids['WORKSPACE_ID']}/reports/{ids['REPORT_ID']}")


if __name__ == "__main__":
    main()
