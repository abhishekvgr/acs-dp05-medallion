/*
    Composition by the eight mutually exclusive Hispanic-origin x race groups.
    Shares sum to exactly 100% each year, which makes this the right input for
    a 100%-stacked chart (unlike "race alone or in combination", which overlaps).
*/
with groups as (

    select
        f.survey_year,
        f.measure_code,
        m.display_label,
        m.sort_order,
        f.estimate,
        f.moe
    from {{ ref('fact_dp05_estimate') }} as f
    inner join {{ ref('dim_measure') }} as m
        on m.measure_code = f.measure_code
    where m.analytic_group = 'ethnicity_exclusive'
      and f.geo_id = '0100000US'

),

calc as (

    select
        g.*,
        {{ safe_div('g.estimate', 'sum(g.estimate) over (partition by g.survey_year)') }} * 100 as share_pct,
        lag(g.estimate) over (partition by g.measure_code order by g.survey_year) as prior_estimate,
        first_value(g.survey_year) over (partition by g.measure_code order by g.survey_year) as base_year,
        first_value(g.estimate) over (partition by g.measure_code order by g.survey_year) as base_estimate
    from groups as g

)

select
    cast(survey_year as smallint) as survey_year,
    cast(base_year as smallint) as base_year,
    measure_code,
    display_label as group_label,
    sort_order,
    cast(estimate as bigint) as population,
    cast(moe as bigint) as moe,
    {{ r4('share_pct') }} as share_pct,
    {{ r4('share_pct - lag(share_pct) over (partition by measure_code order by survey_year)') }} as share_pp_change_yoy,
    {{ r4(safe_div('estimate - prior_estimate', 'prior_estimate') ~ ' * 100') }} as population_yoy_pct,
    {{ r4(cagr_pct('estimate', 'base_estimate', 'survey_year - base_year')) }} as population_cagr_pct
from calc
