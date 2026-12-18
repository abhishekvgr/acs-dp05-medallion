/*
    Are we building homes as fast as we're adding people?

    housing_gap_pp > 0 means population grew faster than the housing stock that
    year (in percentage points). Index columns rebase both series to the first
    vintage = 100 so they can share one axis in Power BI.
*/
with core as (

    select * from {{ ref('int_dp05__yearly_core') }}

),

with_history as (

    select
        survey_year,
        pop_total,
        housing_units,
        lag(pop_total) over (order by survey_year) as prior_pop_total,
        lag(housing_units) over (order by survey_year) as prior_housing_units,
        first_value(survey_year) over (order by survey_year) as base_year,
        first_value(pop_total) over (order by survey_year) as base_pop_total,
        first_value(housing_units) over (order by survey_year) as base_housing_units
    from core

),

growth as (

    select
        *,
        {{ safe_div('pop_total - prior_pop_total', 'prior_pop_total') }} * 100 as pop_yoy_pct,
        {{ safe_div('housing_units - prior_housing_units', 'prior_housing_units') }} * 100 as housing_yoy_pct
    from with_history

)

select
    cast(survey_year as smallint) as survey_year,
    cast(base_year as smallint) as base_year,
    cast(pop_total as bigint) as total_population,
    cast(pop_total - prior_pop_total as bigint) as population_yoy_change,
    {{ r4('pop_yoy_pct') }} as population_yoy_pct,
    {{ r4(safe_div('pop_total', 'base_pop_total') ~ ' * 100') }} as population_index,
    {{ r4(cagr_pct('pop_total', 'base_pop_total', 'survey_year - base_year')) }} as population_cagr_pct,
    cast(housing_units as bigint) as total_housing_units,
    cast(housing_units - prior_housing_units as bigint) as housing_units_yoy_change,
    {{ r4('housing_yoy_pct') }} as housing_units_yoy_pct,
    {{ r4(safe_div('housing_units', 'base_housing_units') ~ ' * 100') }} as housing_units_index,
    {{ r4(cagr_pct('housing_units', 'base_housing_units', 'survey_year - base_year')) }} as housing_units_cagr_pct,
    {{ r4('pop_yoy_pct - housing_yoy_pct') }} as housing_gap_pp,
    {{ r4(safe_div('pop_total', 'housing_units')) }} as persons_per_housing_unit
from growth
