# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver: typed star schema
# MAGIC
# MAGIC Same model as the dbt project (`airflow_dbt/dbt/dp05/models/silver`), in Spark SQL:
# MAGIC
# MAGIC | object | grain |
# MAGIC |---|---|
# MAGIC | `dim_survey_year` | ACS vintage |
# MAGIC | `dim_geography` | Census GEO_ID |
# MAGIC | `dim_measure` | DP05 measure (from the shared catalog) |
# MAGIC | `fact_dp05_estimate` | year × geography × measure |
# MAGIC
# MAGIC The dbt tests are reproduced at the bottom as hard assertions, so a bad
# MAGIC load fails this task instead of quietly flowing into Gold.

# COMMAND ----------

import os

from pyspark.sql import types as T

dbutils.widgets.text("catalog", "acs_dp05")
dbutils.widgets.text("survey_years", "2023,2024,2025")
dbutils.widgets.text("bundle_files_root", "")

catalog = dbutils.widgets.get("catalog")
years = [int(y) for y in dbutils.widgets.get("survey_years").split(",")]
reference_dir = os.path.join(dbutils.widgets.get("bundle_files_root"), "source", "reference")

bronze, silver = f"{catalog}.bronze", f"{catalog}.silver"


def sql(statement: str):
    """Thin wrapper so every statement below reads like a dbt model."""
    return spark.sql(statement.format(bronze=bronze, silver=silver))

# COMMAND ----------

# MAGIC %md ### Reference data (the dbt "seeds")

# COMMAND ----------

catalog_schema = T.StructType([
    T.StructField("measure_code", T.StringType()),
    T.StructField("label_path", T.StringType()),
    T.StructField("measure_label", T.StringType()),
    T.StructField("display_label", T.StringType()),
    T.StructField("section", T.StringType()),
    T.StructField("parent_measure_code", T.StringType()),
    T.StructField("hierarchy_level", T.ShortType()),
    T.StructField("measure_type", T.StringType()),
    T.StructField("unit", T.StringType()),
    T.StructField("analytic_group", T.StringType()),
    T.StructField("age_min", T.ShortType()),
    T.StructField("age_max", T.ShortType()),
    T.StructField("sort_order", T.IntegerType()),
    T.StructField("first_available_year", T.ShortType()),
])
geo_schema = T.StructType([
    T.StructField("geography_name", T.StringType()),
    T.StructField("geo_id", T.StringType()),
    T.StructField("summary_level", T.StringType()),
    T.StructField("summary_level_name", T.StringType()),
])

# Workspace files are readable from the driver; read with pandas and hand to
# Spark rather than pointing the CSV reader at a /Workspace path. Spark can
# read workspace files on serverless, but the behaviour has changed between
# releases.
import pandas as pd  # noqa: E402

for name, schema in (("dp05_measure_catalog", catalog_schema), ("geography_codes", geo_schema)):
    # Everything as text first (empty -> None), then cast to the declared schema.
    pdf = pd.read_csv(os.path.join(reference_dir, f"{name}.csv"), dtype=str, keep_default_na=False)
    rows = [[v if v != "" else None for v in rec] for rec in pdf.itertuples(index=False)]
    as_text = T.StructType([T.StructField(f.name, T.StringType()) for f in schema])
    df = spark.createDataFrame(rows, as_text)
    df = df.select([df[f.name].cast(f.dataType).alias(f.name) for f in schema])
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{silver}.{name}")

# COMMAND ----------

# MAGIC %md ### Staging + label paths

# COMMAND ----------

union_sql = "\nunion all\n".join(
    f"""select survey_year, dataset_id, source_file, file_sha256, geography_name,
               source_row_number, indent_level, label_raw,
               estimate_raw, moe_raw, percent_raw, percent_moe_raw, ingested_at
        from {{bronze}}.dp05_acs1y_{y}"""
    for y in years
)
sql(f"create or replace view {{silver}}.stg_dp05__rows as\n{union_sql}")

# Rebuild the hierarchy from Excel indentation. Each row's ancestor at level k
# is the most recent row above it with indent = k, i.e. a running max of row
# numbers per level. Identical to int_dp05__label_paths.sql in dbt.
sql("""
create or replace view {silver}.int_dp05__label_paths as
with rows as (
    select * from {silver}.stg_dp05__rows
),
ancestors as (
    select
        rows.*,
        max(case when indent_level = 0 then source_row_number end) over w as level0_row,
        max(case when indent_level = 1 then source_row_number end) over w as level1_row,
        max(case when indent_level = 2 then source_row_number end) over w as level2_row,
        max(case when indent_level = 3 then source_row_number end) over w as level3_row
    from rows
    window w as (partition by survey_year order by source_row_number
                 rows between unbounded preceding and current row)
)
select
    a.survey_year, a.dataset_id, a.source_file, a.geography_name,
    a.source_row_number, a.indent_level, a.label_raw,
    concat_ws(' > ',
        case when a.indent_level > 0 then l0.label_raw end,
        case when a.indent_level > 1 then l1.label_raw end,
        case when a.indent_level > 2 then l2.label_raw end,
        case when a.indent_level > 3 then l3.label_raw end,
        a.label_raw) as label_path,
    a.estimate_raw, a.moe_raw, a.percent_raw, a.percent_moe_raw,
    (a.estimate_raw is null) as is_section_header
from ancestors a
left join rows l0 on l0.survey_year = a.survey_year and l0.source_row_number = a.level0_row
left join rows l1 on l1.survey_year = a.survey_year and l1.source_row_number = a.level1_row
left join rows l2 on l2.survey_year = a.survey_year and l2.source_row_number = a.level2_row
left join rows l3 on l3.survey_year = a.survey_year and l3.source_row_number = a.level3_row
""")

# COMMAND ----------

# MAGIC %md ### Dimensions

# COMMAND ----------

sql("""
create or replace table {silver}.dim_survey_year
comment 'One row per ACS vintage, with lineage and comparability flags.'
as
with vintages as (
    select survey_year, min(dataset_id) as dataset_id, min(source_file) as source_file,
           min(file_sha256) as file_sha256, count(*) as source_row_count
    from {silver}.stg_dp05__rows
    group by survey_year
)
select
    cast(survey_year as smallint) as survey_year,
    dataset_id,
    'ACS 1-Year Estimates Data Profiles' as product,
    'DP05' as table_id,
    source_file,
    file_sha256,
    cast(source_row_count as int) as source_row_count,
    cast(lag(survey_year) over (order by survey_year) as smallint) as prior_survey_year,
    -- Detailed White/Black groups were first tabulated from the race question in 2024.
    (survey_year >= 2024) as has_detailed_white_black_groups
from vintages
""")

sql("""
create or replace table {silver}.dim_geography
comment 'Geographies keyed by Census GEO_ID. Nation only for this dataset.'
as
select c.geo_id, o.geography_name, c.summary_level, c.summary_level_name
from (select distinct geography_name from {silver}.stg_dp05__rows) o
join {silver}.geography_codes c on c.geography_name = o.geography_name
""")

sql(f"""
create or replace table {{silver}}.dim_measure
comment 'One row per DP05 measure, from the shared measure catalog.'
as
select
    measure_code, label_path, measure_label, display_label, section,
    nullif(parent_measure_code, '') as parent_measure_code,
    hierarchy_level, measure_type, unit, analytic_group, age_min, age_max,
    sort_order, first_available_year,
    (first_available_year > {min(years)}) as is_new_since_base_year
from {{silver}}.dp05_measure_catalog
""")

# COMMAND ----------

# MAGIC %md ### Fact

# COMMAND ----------

# Same parsing rules as the dbt macros in macros/acs_values.sql:
#   strip , ± % + and spaces; anything still non-numeric -> NULL
#   MOE '*****' = controlled estimate -> 0
#   Percent column only trusted when it actually ends in '%'
NUM = r"case when regexp_replace({c}, '[,±%+ ]', '') rlike '^-?[0-9]+(\\.[0-9]+)?$' then cast(regexp_replace({c}, '[,±%+ ]', '') as decimal(20,4)) end"


def parse_number(col: str) -> str:
    return NUM.format(c=col)


sql(f"""
create or replace table {{silver}}.fact_dp05_estimate
comment 'Typed DP05 estimates. Grain = survey_year x geo_id x measure_code. MOE = published 90% margin of error.'
as
with deduped as (
    select *, row_number() over (partition by survey_year, label_path order by source_row_number) as occurrence
    from {{silver}}.int_dp05__label_paths
    where not is_section_header
),
typed as (
    select
        survey_year, geography_name, label_path, source_row_number,
        {parse_number('estimate_raw')} as estimate,
        case when moe_raw = '*****' then cast(0 as decimal(20,4)) else {parse_number('moe_raw')} end as moe,
        case when right(percent_raw, 1) = '%' then {parse_number('percent_raw')} end as percent,
        {parse_number('percent_moe_raw')} as percent_moe,
        (moe_raw = '*****') as is_moe_controlled
    from deduped
    where occurrence = 1
)
select
    cast(t.survey_year as smallint) as survey_year,
    g.geo_id,
    m.measure_code,
    t.estimate,
    t.moe,
    t.percent,
    t.percent_moe,
    t.is_moe_controlled,
    t.estimate - t.moe as lower_bound_90,
    t.estimate + t.moe as upper_bound_90,
    cast(round(cast(t.moe / 1.645 as double) / nullif(cast(t.estimate as double), 0) * 100, 4) as decimal(18,4)) as cv_pct,
    t.source_row_number
from typed t
join {{silver}}.dim_measure m on m.label_path = t.label_path
join {{silver}}.dim_geography g on g.geography_name = t.geography_name
""")

# Delta constraints document (and enforce on any future writes) the fact grain's
# non-null columns. CREATE OR REPLACE drops them, so re-add each run.
for col in ("survey_year", "geo_id", "measure_code", "estimate", "moe"):
    sql(f"alter table {{silver}}.fact_dp05_estimate alter column {col} set not null")
sql("alter table {silver}.fact_dp05_estimate add constraint moe_non_negative check (moe >= 0)")

# COMMAND ----------

# MAGIC %md ### Data tests (mirror of the dbt tests)

# COMMAND ----------

tests = {
    "indent_level within 0..4":
        "select * from {silver}.stg_dp05__rows where indent_level not between 0 and 4",
    "every label path is cataloged":
        """select p.survey_year, p.label_path from {silver}.int_dp05__label_paths p
           left join {silver}.dim_measure m on m.label_path = p.label_path
           where not p.is_section_header and m.measure_code is null""",
    "repeated rows are identical":
        """select survey_year, label_path from {silver}.int_dp05__label_paths
           where not is_section_header group by survey_year, label_path
           having count(distinct estimate_raw) > 1""",
    "fact grain is unique":
        """select survey_year, geo_id, measure_code from {silver}.fact_dp05_estimate
           group by survey_year, geo_id, measure_code having count(*) > 1""",
    "dim_measure parent exists":
        """select c.measure_code from {silver}.dim_measure c
           left join {silver}.dim_measure p on p.measure_code = c.parent_measure_code
           where c.parent_measure_code is not null and p.measure_code is null""",
    "population components add up":
        """with p as (
             select survey_year,
               sum(case when measure_code = 'POP_TOTAL' then estimate end) as pop_total,
               sum(case when measure_code in ('POP_MALE','POP_FEMALE') then estimate end) as by_sex,
               sum(case when measure_code in ('RACE_ONE','RACE_TWO_PLUS') then estimate end) as by_race_count,
               sum(case when measure_code in ('HISPANIC_ANY_RACE','NOT_HISPANIC') then estimate end) as by_hisp,
               sum(case when measure_code in ('HISPANIC_ANY_RACE','NH_WHITE','NH_BLACK','NH_AIAN','NH_ASIAN',
                                              'NH_NHPI','NH_SOR','NH_TWO_PLUS') then estimate end) as by_excl
             from {silver}.fact_dp05_estimate group by survey_year)
           select * from p where pop_total <> by_sex or pop_total <> by_race_count
                              or pop_total <> by_hisp or pop_total <> by_excl""",
}

failures = {name: sql(q).count() for name, q in tests.items()}
for name, n in failures.items():
    print(f"{'PASS' if n == 0 else 'FAIL'}  {name}" + (f"  ({n} rows)" if n else ""))
assert not any(failures.values()), f"Silver data tests failed: { {k: v for k, v in failures.items() if v} }"

fact_rows = spark.table(f"{silver}.fact_dp05_estimate").count()
print(f"fact_dp05_estimate: {fact_rows} rows")
dbutils.jobs.taskValues.set("fact_rows", fact_rows)
