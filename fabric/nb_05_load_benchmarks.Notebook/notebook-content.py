# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "{{LH_DP05_GOLD_ID}}",
# META       "default_lakehouse_name": "lh_dp05_gold",
# META       "default_lakehouse_workspace_id": "{{WORKSPACE_ID}}"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # 05 · Load pipeline benchmarks for Power BI
#
# Default lakehouse: **lh_dp05_gold**. Loads `benchmarks/*.csv` (uploaded by
# `deploy/publish_benchmarks.py` to `Files/benchmarks/`) into `ops_*` Delta tables,
# so the report's *Pipeline Benchmarks* page reads them through Direct Lake like
# every other table.
#
# These are operational metadata, not Census data, which is why they get an
# `ops_` prefix instead of `gold_`.

# CELL ********************

import json

from pyspark.sql import functions as F

files = "Files/benchmarks"

log_columns = {
    "duration_sec": "double", "run_number": "int",
}
summary_columns = {
    "n": "int", "min_sec": "double", "median_sec": "double", "max_sec": "double",
    "cold_sec": "double", "warm_median_sec": "double", "cold_overhead_sec": "double",
    "first_deploy_sec": "double",
}
scorecard_columns = {"score": "int", "weight": "double"}

targets = {
    "ops_benchmark_runs": ("run_log.csv", log_columns),
    "ops_benchmark_build": ("build_log.csv", log_columns),
    "ops_benchmark_deploy": ("deploy_log.csv", log_columns),
    "ops_benchmark_summary": ("benchmark_summary.csv", summary_columns),
    "ops_tool_scorecard": ("tool_scorecard.csv", scorecard_columns),
}

counts = {}
for table, (file_name, casts) in targets.items():
    # Read as text, then cast the numeric columns explicitly. inferSchema on a
    # 50-row file guesses wrong as soon as a column has blanks.
    df = spark.read.csv(f"{files}/{file_name}", header=True)
    for col, dtype in casts.items():
        if col in df.columns:
            df = df.withColumn(col, F.when(F.col(col) == "", None).otherwise(F.col(col)).cast(dtype))
    if "started_at" in df.columns:
        df = df.withColumn("started_at", F.to_timestamp("started_at")).withColumn("ended_at", F.to_timestamp("ended_at"))
    df.write.mode("overwrite").option("overwriteSchema", "true").format("delta").saveAsTable(table)
    counts[table] = df.count()

print(counts)
notebookutils.notebook.exit(json.dumps(counts))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
