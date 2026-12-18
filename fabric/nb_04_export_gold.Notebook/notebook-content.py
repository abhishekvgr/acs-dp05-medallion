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

# # 04 · Export Gold for parity checks
#
# Default lakehouse: **lh_dp05_gold**. Writes each Gold table as one sorted CSV
# to `Files/exports/`, using the column order and keys from
# `contracts/gold_contract.yml`. Deploy uploads that file to `Files/contracts/`.

# CELL ********************

import json
import os

import yaml

contract = yaml.safe_load(open("/lakehouse/default/Files/contracts/gold_contract.yml"))
export_dir = "/lakehouse/default/Files/exports"
os.makedirs(export_dir, exist_ok=True)

counts = {}
for table, spec in contract["tables"].items():
    cols = [c["name"] for c in spec["columns"]]
    pdf = (
        spark.table(f"lh_dp05_gold.{table}")
        .orderBy(*spec["keys"])
        # Cast in Spark so pandas doesn't turn nullable bigints into floats.
        .selectExpr(*[f"cast({c} as string) as {c}" for c in cols])
        .toPandas()
    )
    pdf.to_csv(f"{export_dir}/{table}.csv", index=False)
    counts[table] = len(pdf)

print(counts)
notebookutils.notebook.exit(json.dumps(counts))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
