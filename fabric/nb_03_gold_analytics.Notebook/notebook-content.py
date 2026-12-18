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

# # 03 · Gold: KPIs, trends and the North Star
#
# Default lakehouse: **lh_dp05_gold**. Port of `airflow_dbt/dbt/dp05/models/gold`. Column names, types and
# rounding follow `contracts/gold_contract.yml`, so the output is diffable
# row-for-row against the Postgres and Fabric builds.
#
# **North Star: persons per housing unit** = population ÷ total housing units.
#
# Numeric convention (same as dbt): compute ratios in `double`, round HALF_UP
# to 4 dp at the end, store as `decimal(18,4)`. Spark and Postgres disagree on
# decimal scale propagation, but they agree on IEEE doubles.

# CELL ********************

silver, gold = "lh_dp05_silver", "lh_dp05_gold"


def safe_div(num: str, den: str) -> str:
    return f"(cast({num} as double) / nullif(cast({den} as double), 0))"


def r4(expr: str) -> str:
    return f"cast(round({expr}, 4) as decimal(18,4))"


def cagr_pct(current: str, base: str, years: str) -> str:
    return (f"case when {years} > 0 then "
            f"(pow({safe_div(current, base)}, 1.0 / cast({years} as double)) - 1) * 100 end")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Shared yearly pivot: an ephemeral model in dbt, a temp view here.
spark.sql(f"""
create or replace temporary view yearly_core as
select
    survey_year,
    max(case when measure_code = 'POP_TOTAL' then estimate end) as pop_total,
    max(case when measure_code = 'HOUSING_UNITS_TOTAL' then estimate end) as housing_units,
    max(case when measure_code = 'MEDIAN_AGE' then estimate end) as median_age,
    max(case when measure_code = 'SEX_RATIO_TOTAL' then estimate end) as sex_ratio,
    max(case when measure_code = 'AGE_UNDER_18' then estimate end) as age_under_18,
    max(case when measure_code = 'AGE_18_PLUS' then estimate end) as age_18_plus,
    max(case when measure_code = 'AGE_65_PLUS' then estimate end) as age_65_plus,
    max(case when measure_code = 'HISPANIC_ANY_RACE' then estimate end) as hispanic_any_race,
    max(case when measure_code = 'CVAP_TOTAL' then estimate end) as cvap_total,
    max(case when measure_code = 'CVAP_MALE' then estimate end) as cvap_male,
    max(case when measure_code = 'CVAP_FEMALE' then estimate end) as cvap_female
from {silver}.fact_dp05_estimate
where geo_id = '0100000US'
group by survey_year
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Population vs housing

# CELL ********************

spark.sql(f"""
create or replace table {gold}.gold_population_housing_trend
comment 'Population vs housing stock growth, indexed to the base year, with the housing gap.'
as
with h as (
    select
        survey_year, pop_total, housing_units,
        lag(pop_total) over (order by survey_year) as prior_pop_total,
        lag(housing_units) over (order by survey_year) as prior_housing_units,
        first_value(survey_year) over (order by survey_year) as base_year,
        first_value(pop_total) over (order by survey_year) as base_pop_total,
        first_value(housing_units) over (order by survey_year) as base_housing_units
    from yearly_core
),
g as (
    select *,
        {safe_div('pop_total - prior_pop_total', 'prior_pop_total')} * 100 as pop_yoy_pct,
        {safe_div('housing_units - prior_housing_units', 'prior_housing_units')} * 100 as housing_yoy_pct
    from h
)
select
    cast(survey_year as smallint) as survey_year,
    cast(base_year as smallint) as base_year,
    cast(pop_total as bigint) as total_population,
    cast(pop_total - prior_pop_total as bigint) as population_yoy_change,
    {r4('pop_yoy_pct')} as population_yoy_pct,
    {r4(safe_div('pop_total', 'base_pop_total') + ' * 100')} as population_index,
    {r4(cagr_pct('pop_total', 'base_pop_total', 'survey_year - base_year'))} as population_cagr_pct,
    cast(housing_units as bigint) as total_housing_units,
    cast(housing_units - prior_housing_units as bigint) as housing_units_yoy_change,
    {r4('housing_yoy_pct')} as housing_units_yoy_pct,
    {r4(safe_div('housing_units', 'base_housing_units') + ' * 100')} as housing_units_index,
    {r4(cagr_pct('housing_units', 'base_housing_units', 'survey_year - base_year'))} as housing_units_cagr_pct,
    {r4('pop_yoy_pct - housing_yoy_pct')} as housing_gap_pp,
    {r4(safe_div('pop_total', 'housing_units'))} as persons_per_housing_unit
from g
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Diversity (Simpson index over the 8 mutually exclusive groups)

# CELL ********************

spark.sql(f"""
create or replace table {gold}.gold_diversity_index_trend
comment 'Simpson diversity index (1 - sum p^2) and effective number of groups by year.'
as
with groups as (
    select f.survey_year, f.measure_code, f.estimate
    from {silver}.fact_dp05_estimate f
    join {silver}.dim_measure m on m.measure_code = f.measure_code
    where m.analytic_group = 'ethnicity_exclusive' and f.geo_id = '0100000US'
),
shares as (
    select *, {safe_div('estimate', 'sum(estimate) over (partition by survey_year)')} as share
    from groups
),
ranked as (
    select *, row_number() over (partition by survey_year order by share desc) as share_rank
    from shares
),
per_year as (
    select
        survey_year,
        count(*) as group_count,
        sum(estimate) as population_covered,
        1 - sum(share * share) as diversity_index,
        1 / sum(share * share) as effective_number_of_groups,
        max(case when share_rank = 1 then measure_code end) as largest_group_code,
        max(case when share_rank = 1 then share end) * 100 as largest_group_share_pct
    from ranked
    group by survey_year
)
select
    cast(survey_year as smallint) as survey_year,
    cast(group_count as int) as group_count,
    cast(population_covered as bigint) as population_covered,
    {r4('diversity_index')} as diversity_index,
    {r4('diversity_index - lag(diversity_index) over (order by survey_year)')} as diversity_index_yoy_change,
    {r4('effective_number_of_groups')} as effective_number_of_groups,
    largest_group_code,
    {r4('largest_group_share_pct')} as largest_group_share_pct
from per_year
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### KPI scorecard (North Star)

# CELL ********************

spark.sql(f"""
create or replace table {gold}.gold_kpi_scorecard
comment 'One row per year: North Star (persons per housing unit) + supporting KPIs.'
as
with r as (
    select
        survey_year, pop_total, housing_units, median_age, sex_ratio, cvap_total,
        {safe_div('pop_total', 'housing_units')} as persons_per_housing_unit,
        age_18_plus - age_65_plus as working_age_18_64,
        {safe_div('age_under_18', 'age_18_plus - age_65_plus')} * 100 as youth_dependency_ratio,
        {safe_div('age_65_plus', 'age_18_plus - age_65_plus')} * 100 as old_age_dependency_ratio,
        {safe_div('age_under_18 + age_65_plus', 'age_18_plus - age_65_plus')} * 100 as total_dependency_ratio,
        {safe_div('age_65_plus', 'age_under_18')} * 100 as aging_index,
        {safe_div('hispanic_any_race', 'pop_total')} * 100 as hispanic_share_pct,
        {safe_div('cvap_total', 'age_18_plus')} * 100 as cvap_share_of_adults_pct,
        {safe_div('pop_total', 'lag(pop_total) over (order by survey_year)')} * 100 - 100 as population_yoy_pct,
        {safe_div('housing_units', 'lag(housing_units) over (order by survey_year)')} * 100 - 100 as housing_units_yoy_pct
    from yearly_core
)
select
    cast(r.survey_year as smallint) as survey_year,
    {r4('r.persons_per_housing_unit')} as persons_per_housing_unit,
    {r4('r.persons_per_housing_unit - lag(r.persons_per_housing_unit) over (order by r.survey_year)')} as persons_per_housing_unit_yoy_change,
    cast(r.pop_total as bigint) as total_population,
    {r4('r.population_yoy_pct')} as population_yoy_pct,
    cast(r.housing_units as bigint) as total_housing_units,
    {r4('r.housing_units_yoy_pct')} as housing_units_yoy_pct,
    {r4('r.median_age')} as median_age,
    {r4('r.sex_ratio')} as sex_ratio_males_per_100_females,
    cast(r.working_age_18_64 as bigint) as working_age_population_18_64,
    {r4('r.youth_dependency_ratio')} as youth_dependency_ratio,
    {r4('r.old_age_dependency_ratio')} as old_age_dependency_ratio,
    {r4('r.total_dependency_ratio')} as total_dependency_ratio,
    {r4('r.aging_index')} as aging_index,
    {r4('r.hispanic_share_pct')} as hispanic_share_pct,
    d.diversity_index,
    cast(r.cvap_total as bigint) as citizen_voting_age_population,
    {r4('r.cvap_share_of_adults_pct')} as cvap_share_of_adults_pct
from r
left join {gold}.gold_diversity_index_trend d on d.survey_year = r.survey_year
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Age structure

# CELL ********************

spark.sql(f"""
create or replace table {gold}.gold_age_structure_trend
comment 'Population by DP05 age band and year, with shares and pp changes.'
as
with bands as (
    select f.survey_year, f.measure_code, m.display_label, m.age_min, m.age_max, m.sort_order,
           f.estimate, f.moe
    from {silver}.fact_dp05_estimate f
    join {silver}.dim_measure m on m.measure_code = f.measure_code
    where m.analytic_group = 'age_band' and f.geo_id = '0100000US'
),
shares as (
    select b.*,
        {safe_div('b.estimate', 'c.pop_total')} * 100 as share_pct,
        lag(b.estimate) over (partition by b.measure_code order by b.survey_year) as prior_estimate
    from bands b
    join yearly_core c on c.survey_year = b.survey_year
)
select
    cast(survey_year as smallint) as survey_year,
    measure_code,
    display_label as age_band,
    age_min,
    age_max,
    case when age_min < 20 then 'Youth (0-19)'
         when age_min < 65 then 'Working age (20-64)'
         else 'Seniors (65+)' end as life_stage,
    sort_order,
    cast(estimate as bigint) as population,
    cast(moe as bigint) as moe,
    {r4('share_pct')} as share_of_population_pct,
    {r4('share_pct - lag(share_pct) over (partition by measure_code order by survey_year)')} as share_pp_change_yoy,
    {r4(safe_div('estimate - prior_estimate', 'prior_estimate') + ' * 100')} as population_yoy_pct
from shares
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Race & ethnicity composition

# CELL ********************

spark.sql(f"""
create or replace table {gold}.gold_race_ethnicity_trend
comment 'Mutually exclusive Hispanic-origin x race composition by year.'
as
with groups as (
    select f.survey_year, f.measure_code, m.display_label, m.sort_order, f.estimate, f.moe
    from {silver}.fact_dp05_estimate f
    join {silver}.dim_measure m on m.measure_code = f.measure_code
    where m.analytic_group = 'ethnicity_exclusive' and f.geo_id = '0100000US'
),
calc as (
    select g.*,
        {safe_div('g.estimate', 'sum(g.estimate) over (partition by g.survey_year)')} * 100 as share_pct,
        lag(g.estimate) over (partition by g.measure_code order by g.survey_year) as prior_estimate,
        first_value(g.survey_year) over (partition by g.measure_code order by g.survey_year) as base_year,
        first_value(g.estimate) over (partition by g.measure_code order by g.survey_year) as base_estimate
    from groups g
)
select
    cast(survey_year as smallint) as survey_year,
    cast(base_year as smallint) as base_year,
    measure_code,
    display_label as group_label,
    sort_order,
    cast(estimate as bigint) as population,
    cast(moe as bigint) as moe,
    {r4('share_pct')} as share_pct,
    {r4('share_pct - lag(share_pct) over (partition by measure_code order by survey_year)')} as share_pp_change_yoy,
    {r4(safe_div('estimate - prior_estimate', 'prior_estimate') + ' * 100')} as population_yoy_pct,
    {r4(cagr_pct('estimate', 'base_estimate', 'survey_year - base_year'))} as population_cagr_pct
from calc
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Detailed origin growth with MOE significance
# `SE_diff = sqrt(MOE1² + MOE2²) / 1.645`, significant at 90% when `|z| > 1.645`.

# CELL ********************

z = safe_div("yoy_change", "change_moe_90 / 1.645")
spark.sql(f"""
create or replace table {gold}.gold_detailed_origin_growth
comment 'YoY growth of detailed origin groups with MOE-based significance testing.'
as
with detail as (
    select
        f.survey_year, f.measure_code, m.measure_label, parent.measure_label as parent_group,
        f.estimate, f.moe,
        lag(f.estimate) over (partition by f.measure_code order by f.survey_year) as prior_estimate,
        lag(f.moe) over (partition by f.measure_code order by f.survey_year) as prior_moe
    from {silver}.fact_dp05_estimate f
    join {silver}.dim_measure m on m.measure_code = f.measure_code
    left join {silver}.dim_measure parent on parent.measure_code = m.parent_measure_code
    where m.analytic_group = 'detailed_origin' and f.geo_id = '0100000US'
),
stats as (
    select *,
        estimate - prior_estimate as yoy_change,
        {safe_div('estimate - prior_estimate', 'prior_estimate')} * 100 as yoy_pct,
        sqrt(moe * moe + prior_moe * prior_moe) as change_moe_90
    from detail
)
select
    cast(survey_year as smallint) as survey_year,
    measure_code,
    measure_label as group_label,
    parent_group,
    cast(estimate as bigint) as population,
    cast(moe as bigint) as moe,
    cast(prior_estimate as bigint) as prior_year_population,
    cast(prior_moe as bigint) as prior_year_moe,
    cast(yoy_change as bigint) as yoy_change,
    {r4('yoy_pct')} as yoy_pct,
    {r4('change_moe_90')} as change_moe_90,
    {r4(z)} as z_score,
    case when yoy_change is null then null
         when change_moe_90 = 0 then yoy_change <> 0
         else abs({z}) > 1.645 end as is_significant_90,
    case when yoy_pct is not null then cast(rank() over (
        partition by survey_year, (yoy_pct is null) order by yoy_pct desc) as int) end as growth_rank
from stats
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Sex ratio and CVAP

# CELL ********************

segments = [
    ("All ages", 1, "POP_MALE", "POP_FEMALE", "SEX_RATIO_TOTAL"),
    ("18 years and over", 2, "AGE_18_PLUS_MALE", "AGE_18_PLUS_FEMALE", "SEX_RATIO_18_PLUS"),
    ("65 years and over", 3, "AGE_65_PLUS_MALE", "AGE_65_PLUS_FEMALE", "SEX_RATIO_65_PLUS"),
]
segment_sql = "\nunion all\n".join(
    f"""select survey_year, '{label}' as population_segment, {sort} as segment_sort,
           max(case when measure_code = '{m}' then estimate end) as males,
           max(case when measure_code = '{f}' then estimate end) as females,
           max(case when measure_code = '{r}' then estimate end) as sex_ratio_published
        from {silver}.fact_dp05_estimate where geo_id = '0100000US' group by survey_year"""
    for label, sort, m, f, r in segments
)
spark.sql(f"""
create or replace table {gold}.gold_sex_ratio_trend
comment 'Sex ratio by population segment (all ages, 18+, 65+).'
as
with segments as ({segment_sql})
select
    cast(survey_year as smallint) as survey_year,
    population_segment,
    segment_sort,
    cast(males as bigint) as males,
    cast(females as bigint) as females,
    {r4('sex_ratio_published')} as sex_ratio_published,
    {r4(safe_div('males', 'females') + ' * 100')} as sex_ratio_computed,
    {r4(safe_div('females', 'males + females') + ' * 100')} as female_share_pct,
    {r4('sex_ratio_published - lag(sex_ratio_published) over (partition by population_segment order by survey_year)')} as sex_ratio_yoy_change
from segments
""")

prior_cvap = "lag(cvap_total) over (order by survey_year)"
spark.sql(f"""
create or replace table {gold}.gold_voting_age_citizen_trend
comment 'Citizen voting-age population vs all adults.'
as
select
    cast(survey_year as smallint) as survey_year,
    cast(cvap_total as bigint) as cvap_total,
    cast(cvap_male as bigint) as cvap_male,
    cast(cvap_female as bigint) as cvap_female,
    cast(age_18_plus as bigint) as adult_population_18_plus,
    cast(age_18_plus - cvap_total as bigint) as non_citizen_adults_est,
    {r4(safe_div('cvap_total', 'age_18_plus') + ' * 100')} as cvap_share_of_adults_pct,
    {r4(safe_div('cvap_female', 'cvap_total') + ' * 100')} as cvap_female_share_pct,
    cast(cvap_total - {prior_cvap} as bigint) as cvap_yoy_change,
    {r4(safe_div(f'cvap_total - {prior_cvap}', prior_cvap) + ' * 100')} as cvap_yoy_pct
from yearly_core
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Gold data tests

# CELL ********************

tests = {
    "north star present and plausible":
        f"select * from {gold}.gold_kpi_scorecard where persons_per_housing_unit is null or persons_per_housing_unit not between 1 and 5",
    "diversity index in [0,1]":
        f"select * from {gold}.gold_diversity_index_trend where diversity_index not between 0 and 1 or group_count <> 8",
    "ethnicity shares sum to 100":
        f"select survey_year from {gold}.gold_race_ethnicity_trend group by survey_year having abs(sum(share_pct) - 100) > 0.001",
    "age structure grain unique":
        f"select survey_year, measure_code from {gold}.gold_age_structure_trend group by survey_year, measure_code having count(*) > 1",
    "detailed origin grain unique":
        f"select survey_year, measure_code from {gold}.gold_detailed_origin_growth group by survey_year, measure_code having count(*) > 1",
}
failures = {name: spark.sql(q).count() for name, q in tests.items()}
for name, n in failures.items():
    print(f"{'PASS' if n == 0 else 'FAIL'}  {name}")
assert not any(failures.values()), f"Gold data tests failed: {failures}"

display(spark.table(f"{gold}.gold_kpi_scorecard").orderBy("survey_year"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
