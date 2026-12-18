/*
    Age distribution by year, in the 13 bands DP05 publishes. Shares are
    recomputed from counts (not taken from Census' rounded Percent column) so
    pp-changes aren't dominated by 0.1% rounding noise.
*/
with bands as (

    select
        f.survey_year,
        f.measure_code,
        m.display_label,
        m.age_min,
        m.age_max,
        m.sort_order,
        f.estimate,
        f.moe
    from {{ ref('fact_dp05_estimate') }} as f
    inner join {{ ref('dim_measure') }} as m
        on m.measure_code = f.measure_code
    where m.analytic_group = 'age_band'
      and f.geo_id = '0100000US'

),

shares as (

    select
        b.*,
        {{ safe_div('b.estimate', 'c.pop_total') }} * 100 as share_pct,
        lag(b.estimate) over (partition by b.measure_code order by b.survey_year) as prior_estimate
    from bands as b
    inner join {{ ref('int_dp05__yearly_core') }} as c
        on c.survey_year = b.survey_year

)

select
    cast(survey_year as smallint) as survey_year,
    measure_code,
    display_label as age_band,
    age_min,
    age_max,
    -- DP05's bands break at 19/20, not 17/18, so "youth" is 0-19 here.
    case
        when age_min < 20 then 'Youth (0-19)'
        when age_min < 65 then 'Working age (20-64)'
        else 'Seniors (65+)'
    end as life_stage,
    sort_order,
    cast(estimate as bigint) as population,
    cast(moe as bigint) as moe,
    {{ r4('share_pct') }} as share_of_population_pct,
    {{ r4('share_pct - lag(share_pct) over (partition by measure_code order by survey_year)') }} as share_pp_change_yoy,
    {{ r4(safe_div('estimate - prior_estimate', 'prior_estimate') ~ ' * 100') }} as population_yoy_pct
from shares
