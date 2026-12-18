/*
    Sex ratio for the three population segments DP05 publishes. The published
    ratio is rounded to 0.1, so we also carry a recomputed one for small
    year-over-year moves.
*/
with f as (

    select survey_year, measure_code, estimate
    from {{ ref('fact_dp05_estimate') }}
    where geo_id = '0100000US'

),

segments as (

    select
        survey_year,
        'All ages' as population_segment,
        1 as segment_sort,
        max(case when measure_code = 'POP_MALE' then estimate end) as males,
        max(case when measure_code = 'POP_FEMALE' then estimate end) as females,
        max(case when measure_code = 'SEX_RATIO_TOTAL' then estimate end) as sex_ratio_published
    from f group by survey_year

    union all

    select
        survey_year,
        '18 years and over',
        2,
        max(case when measure_code = 'AGE_18_PLUS_MALE' then estimate end),
        max(case when measure_code = 'AGE_18_PLUS_FEMALE' then estimate end),
        max(case when measure_code = 'SEX_RATIO_18_PLUS' then estimate end)
    from f group by survey_year

    union all

    select
        survey_year,
        '65 years and over',
        3,
        max(case when measure_code = 'AGE_65_PLUS_MALE' then estimate end),
        max(case when measure_code = 'AGE_65_PLUS_FEMALE' then estimate end),
        max(case when measure_code = 'SEX_RATIO_65_PLUS' then estimate end)
    from f group by survey_year

)

select
    cast(survey_year as smallint) as survey_year,
    population_segment,
    segment_sort,
    cast(males as bigint) as males,
    cast(females as bigint) as females,
    {{ r4('sex_ratio_published') }} as sex_ratio_published,
    {{ r4(safe_div('males', 'females') ~ ' * 100') }} as sex_ratio_computed,
    {{ r4(safe_div('females', 'males + females') ~ ' * 100') }} as female_share_pct,
    {{ r4('sex_ratio_published - lag(sex_ratio_published) over (partition by population_segment order by survey_year)') }} as sex_ratio_yoy_change
from segments
