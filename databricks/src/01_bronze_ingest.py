# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze: DP05 workbooks → one Delta table per vintage
# MAGIC
# MAGIC * Copies each workbook into the `bronze.raw_files` volume (immutable landing copy).
# MAGIC * Parses it with the shared openpyxl parser. Spark can't read Excel cell
# MAGIC   *indentation*, and indentation is the only place DP05 stores its hierarchy.
# MAGIC * Overwrites `bronze.dp05_acs1y_<year>`. Bronze is a full snapshot of
# MAGIC   one file, so overwrite (not MERGE) is the correct, idempotent semantics.

# COMMAND ----------

# MAGIC %pip install -q openpyxl==3.1.5

# COMMAND ----------

import os
import shutil
import sys
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql import types as T

dbutils.widgets.text("catalog", "acs_dp05")
dbutils.widgets.text("survey_years", "2023,2024,2025")
dbutils.widgets.text("bundle_files_root", "")

catalog = dbutils.widgets.get("catalog")
years = [int(y) for y in dbutils.widgets.get("survey_years").split(",")]
files_root = dbutils.widgets.get("bundle_files_root")

# The bundle syncs ../source alongside the code, so the workbooks ship with it.
source_dir = os.path.join(files_root, "source", "raw")
landing_dir = f"/Volumes/{catalog}/bronze/raw_files"

# Notebooks run with CWD = their own folder, so the vendored parser is ./common.
# (bundle_files_root is the *repo* root because sync.paths reaches outside the
# bundle, so don't build code paths from it.)
sys.path.append(os.path.join(os.getcwd(), "common"))
from dp05_excel_parser import BRONZE_COLUMNS, parse_dp05_workbook, rows_as_dicts  # noqa: E402

# COMMAND ----------

# Explicit schema: Bronze must not depend on type inference. Every value column
# stays a string, exactly like the Postgres stack.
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
    file_name = f"ACSDP1Y{year}.DP05.xlsx"
    src = os.path.join(source_dir, file_name)

    # Land an immutable copy first; parse from the landed copy so what we
    # ingested is exactly what we kept.
    landed = os.path.join(landing_dir, str(year), file_name)
    os.makedirs(os.path.dirname(landed), exist_ok=True)
    shutil.copyfile(src, landed)

    rows = parse_dp05_workbook(landed)
    if rows[0].survey_year != year:
        raise ValueError(f"{file_name} says VINTAGE={rows[0].survey_year}, expected {year}")

    df = (
        spark.createDataFrame([tuple(r[c] for c in BRONZE_COLUMNS) for r in rows_as_dicts(rows)], bronze_schema)
        .withColumn("ingested_at", F.lit(datetime.now(timezone.utc)).cast("timestamp"))
    )
    table = f"{catalog}.bronze.dp05_acs1y_{year}"
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
    spark.sql(f"COMMENT ON TABLE {table} IS 'Raw ACS 1-year DP05 ({year}) as exported from data.census.gov. Values untouched.'")
    loaded[table] = df.count()

print(loaded)
dbutils.jobs.taskValues.set("bronze_row_counts", loaded)
