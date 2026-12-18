/*
    Which detailed origin groups (Asian Indian, Mexican, Nigerian, ...) are
    growing fastest, and is the change real or survey noise?

    Significance follows the Census "Comparing ACS Data" guidance:
        SE_diff = sqrt(MOE1^2 + MOE2^2) / 1.645
        z       = (est2 - est1) / SE_diff
        significant at 90% if |z| > 1.645
    (Ignores the covariance between overlapping 1-year samples, which is the
    standard, slightly conservative simplification.)

    Detailed White/Black groups first appear in 2024, so their first YoY is 2025.
    They show up for 2024 with NULL growth rather than being dropped.
*/
with detail as (

    select
        f.survey_year,
        f.measure_code,
        m.measure_label,
        parent.measure_label as parent_group,
        f.estimate,
        f.moe,
        lag(f.estimate) over (partition by f.measure_code order by f.survey_year) as prior_estimate,
        lag(f.moe) over (partition by f.measure_code order by f.survey_year) as prior_moe
    from {{ ref('fact_dp05_estimate') }} as f
    inner join {{ ref('dim_measure') }} as m
        on m.measure_code = f.measure_code
    left join {{ ref('dim_measure') }} as parent
        on parent.measure_code = m.parent_measure_code
    where m.analytic_group = 'detailed_origin'
      and f.geo_id = '0100000US'

),

stats as (

    select
        *,
        estimate - prior_estimate as yoy_change,
        {{ safe_div('estimate - prior_estimate', 'prior_estimate') }} * 100 as yoy_pct,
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
    {{ r4('yoy_pct') }} as yoy_pct,
    {{ r4('change_moe_90') }} as change_moe_90,
    {{ r4(safe_div('yoy_change', 'change_moe_90 / 1.645')) }} as z_score,
    case
        when yoy_change is null then null
        when change_moe_90 = 0 then yoy_change <> 0
        else abs({{ safe_div('yoy_change', 'change_moe_90 / 1.645') }}) > 1.645
    end as is_significant_90,
    -- Rank on the unrounded value so near-ties don't collapse after round().
    case
        when yoy_pct is not null then cast(rank() over (
            partition by survey_year, (yoy_pct is null)
            order by yoy_pct desc
        ) as integer)
    end as growth_rank
from stats
