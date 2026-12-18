/*
    DP05 controls total population, sex and Hispanic origin to the official
    population estimates, so these partitions must add up exactly. A failure
    here almost always means a parsing problem (a stray comma, a mis-mapped path),
    not a Census error.
*/
with f as (
    select survey_year, measure_code, estimate
    from {{ ref('fact_dp05_estimate') }}
),

pivoted as (
    select
        survey_year,
        sum(case when measure_code = 'POP_TOTAL' then estimate end) as pop_total,
        sum(case when measure_code in ('POP_MALE', 'POP_FEMALE') then estimate end) as by_sex,
        sum(case when measure_code in ('RACE_ONE', 'RACE_TWO_PLUS') then estimate end) as by_race_count,
        sum(case when measure_code in ('HISPANIC_ANY_RACE', 'NOT_HISPANIC') then estimate end) as by_hispanic_origin,
        sum(case when measure_code in (
            'HISPANIC_ANY_RACE', 'NH_WHITE', 'NH_BLACK', 'NH_AIAN', 'NH_ASIAN',
            'NH_NHPI', 'NH_SOR', 'NH_TWO_PLUS') then estimate end) as by_ethnicity_exclusive
    from f
    group by survey_year
)

select *
from pivoted
where pop_total <> by_sex
   or pop_total <> by_race_count
   or pop_total <> by_hispanic_origin
   or pop_total <> by_ethnicity_exclusive
