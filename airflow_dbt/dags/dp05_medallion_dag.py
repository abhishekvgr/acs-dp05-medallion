"""
DP05 medallion pipeline: Excel -> Bronze (Python) -> Silver/Gold (dbt) -> CSV export.

    validate_source_files
            |
    load_bronze  (mapped: one task per vintage)
            |
    dbt_seed -> dbt_build_silver -> dbt_build_gold
            |
    export_gold

Why split dbt into three tasks instead of one `dbt build`?
    It gives the Airflow grid (and our benchmark collector) a duration per
    medallion layer, and a failed Gold test can be retried without rebuilding
    Silver. The cost is three dbt start-ups (~3s each), which is fine here.

Schedule is None: Census publishes 1-year data once a year, so this is
triggered manually (or by a sensor on the release) rather than on a cron.
"""

from __future__ import annotations

import os
from pathlib import Path

import pendulum
import yaml
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

WAREHOUSE_CONN_ID = "dp05_warehouse"
SOURCE_DIR = Path(os.environ.get("DP05_SOURCE_DIR", "/opt/source/raw"))
GOLD_EXPORT_DIR = Path(os.environ.get("DP05_GOLD_EXPORT_DIR", "/opt/airflow/output/gold"))
CONTRACT_PATH = Path(os.environ.get("DP05_GOLD_CONTRACT", "/opt/contracts/gold_contract.yml"))

# dbt writes target/ and logs/ next to the project by default. The project dir
# is bind-mounted from the host, so redirect those to keep host runs and
# container runs from clobbering each other's partial-parse state.
DBT_ENV = "DBT_TARGET_PATH=/tmp/dbt/target DBT_LOG_PATH=/tmp/dbt/logs"
DBT = f'{DBT_ENV} "$DBT_BIN" --no-use-colors'
DBT_ARGS = '--target docker --project-dir "$DBT_PROJECT_DIR" --profiles-dir "$DBT_PROFILES_DIR"'


@dag(
    dag_id="dp05_medallion",
    description="ACS DP05 demographic & housing estimates: bronze/silver/gold",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": pendulum.duration(seconds=30)},
    tags=["acs", "census", "dp05", "medallion", "dbt"],
    doc_md=__doc__,
)
def dp05_medallion():
    @task
    def validate_source_files() -> list[dict]:
        """Fail fast if a vintage is missing, instead of half-loading Bronze."""
        files = sorted(SOURCE_DIR.glob("ACSDP1Y*.DP05.xlsx"))
        if not files:
            raise FileNotFoundError(f"No DP05 workbooks under {SOURCE_DIR}")
        # File names follow the data.census.gov table id: ACSDP1Y<year>.DP05.xlsx
        return [{"year": int(f.name[7:11]), "path": str(f)} for f in files]

    @task
    def load_bronze(source: dict) -> int:
        # Imported inside the task so DAG parsing doesn't pay for openpyxl.
        from load_bronze import load_workbook_to_bronze

        conn = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID).get_conn()
        try:
            return load_workbook_to_bronze(conn, source["path"], expected_year=source["year"])
        finally:
            conn.close()

    @task.bash
    def dbt_seed() -> str:
        return f"{DBT} seed {DBT_ARGS}"

    @task.bash
    def dbt_build_silver() -> str:
        return f"{DBT} build --select path:models/silver {DBT_ARGS}"

    @task.bash
    def dbt_build_gold() -> str:
        return f"{DBT} build --select path:models/gold {DBT_ARGS}"

    @task
    def export_gold() -> dict:
        """Dump every Gold table to CSV, sorted by its contract keys.

        These files are what scripts/compare_gold_outputs.py diffs against the
        Fabric and Databricks exports.
        """
        from load_bronze import copy_to_file

        contract = yaml.safe_load(CONTRACT_PATH.read_text())
        GOLD_EXPORT_DIR.mkdir(parents=True, exist_ok=True)
        hook = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID)
        counts = {}
        with hook.get_conn() as conn, conn.cursor() as cur:
            for table, spec in contract["tables"].items():
                cols = ", ".join(c["name"] for c in spec["columns"])
                order = ", ".join(spec["keys"])
                out = GOLD_EXPORT_DIR / f"{table}.csv"
                with open(out, "w") as fh:
                    copy_to_file(
                        cur,
                        f"copy (select {cols} from gold.{table} order by {order}) "
                        "to stdout with (format csv, header true)",
                        fh,
                    )
                cur.execute(f"select count(*) from gold.{table}")
                counts[table] = cur.fetchone()[0]
        return counts

    sources = validate_source_files()
    bronze = load_bronze.expand(source=sources)
    bronze >> dbt_seed() >> dbt_build_silver() >> dbt_build_gold() >> export_gold()


dp05_medallion()
