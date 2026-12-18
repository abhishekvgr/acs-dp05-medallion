# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup Unity Catalog objects
# MAGIC
# MAGIC Idempotent. Creates the catalog, one schema per medallion layer, and a
# MAGIC volume that keeps an immutable copy of every source workbook we ingest.
# MAGIC Running it on every job run costs ~1s and means a fresh workspace needs
# MAGIC nothing but `bundle deploy`.

# COMMAND ----------

dbutils.widgets.text("catalog", "acs_dp05")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog} COMMENT 'ACS DP05 demographic & housing estimates (medallion)'")

layer_comments = {
    "bronze": "Raw DP05 per vintage, one table per year. Text only, as published.",
    "silver": "Typed, conformed star schema (dims + fact).",
    "gold": "Analytics marts: KPIs, trends, North Star.",
}
for schema, comment in layer_comments.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} COMMENT '{comment}'")

spark.sql(
    f"CREATE VOLUME IF NOT EXISTS {catalog}.bronze.raw_files "
    "COMMENT 'Landing zone: every ingested DP05 workbook, kept as-is for replay/audit'"
)
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.gold.exports COMMENT 'CSV exports of gold tables for cross-stack parity checks'")

display(spark.sql(f"SHOW SCHEMAS IN {catalog}"))
