# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Export Gold for parity checks
# MAGIC
# MAGIC Writes each Gold table as a single sorted CSV into the `gold.exports`
# MAGIC volume, using the column order and keys from `contracts/gold_contract.yml`.
# MAGIC `scripts/compare_gold_outputs.py` diffs these against the dbt reference.

# COMMAND ----------

# MAGIC %pip install -q pyyaml

# COMMAND ----------

import os

import yaml

dbutils.widgets.text("catalog", "acs_dp05")
dbutils.widgets.text("bundle_files_root", "")
catalog = dbutils.widgets.get("catalog")
contract_path = os.path.join(dbutils.widgets.get("bundle_files_root"), "contracts", "gold_contract.yml")
export_dir = f"/Volumes/{catalog}/gold/exports"

contract = yaml.safe_load(open(contract_path))
counts = {}
for table, spec in contract["tables"].items():
    cols = [c["name"] for c in spec["columns"]]
    df = (
        spark.table(f"{catalog}.gold.{table}")
        .orderBy(*spec["keys"])
        # Cast to string in Spark so pandas doesn't turn nullable bigints into floats.
        .selectExpr(*[f"cast({c} as string) as {c}" for c in cols])
    )
    pdf = df.toPandas()
    pdf.to_csv(os.path.join(export_dir, f"{table}.csv"), index=False)
    counts[table] = len(pdf)

print(counts)
