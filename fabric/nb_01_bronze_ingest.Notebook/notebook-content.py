# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "{{LH_DP05_BRONZE_ID}}",
# META       "default_lakehouse_name": "lh_dp05_bronze",
# META       "default_lakehouse_workspace_id": "{{WORKSPACE_ID}}"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # 01 · Bronze: DP05 workbooks → one Delta table per vintage
#
# Default lakehouse: **lh_dp05_bronze**.
#
# * `deploy/deploy_fabric.sh` uploads the workbooks to `Files/raw/` and the shared
#   parser to `Files/code/`. Both are visible to Python through the
#   `/lakehouse/default` mount.
# * Parses each workbook with openpyxl (bundled in the Fabric runtime). Spark can't
#   read Excel cell indentation, and indentation is DP05's only hierarchy.
# * Overwrites `dp05_acs1y_<year>`. Bronze is a full snapshot of one file, so
#   overwrite is the idempotent choice.

# PARAMETERS CELL ********************

survey_years = "2023,2024,2025"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json
import sys
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql import types as T

years = [int(y) for y in survey_years.split(",")]
source_dir = "/lakehouse/default/Files/raw"

# Same parser file the other two stacks use, uploaded at deploy time.
sys.path.append("/lakehouse/default/Files/code")
from dp05_excel_parser import BRONZE_COLUMNS, parse_dp05_workbook, rows_as_dicts  # noqa: E402

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Explicit schema: every value column stays a string, like Postgres and Databricks.
bronze_schema = T.StructType(
    [
        T.StructField(c, T.IntegerType() if c == "source_row_number"
                      else T.ShortType() if c in ("indent_level", "survey_year")
                      else T.StringType(), nullable=c not in ("source_row_number", "indent_level", "survey_year"))
        for c in BRONZE_COLUMNS
    ]
)

loaded = {}
for year in years:
    path = f"{source_dir}/ACSDP1Y{year}.DP05.xlsx"
    rows = parse_dp05_workbook(path)
    if rows[0].survey_year != year:
        raise ValueError(f"{path} says VINTAGE={rows[0].survey_year}, expected {year}")

    df = (
        spark.createDataFrame([tuple(r[c] for c in BRONZE_COLUMNS) for r in rows_as_dicts(rows)], bronze_schema)
        .withColumn("ingested_at", F.lit(datetime.now(timezone.utc)).cast("timestamp"))
    )
    table = f"dp05_acs1y_{year}"
    df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable(table)
    loaded[table] = len(rows)

print(loaded)
notebookutils.notebook.exit(json.dumps(loaded))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
