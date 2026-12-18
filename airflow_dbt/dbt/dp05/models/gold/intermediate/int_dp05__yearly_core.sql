/*
    One row per year with the handful of headline measures most Gold models
    need. Ephemeral: it's inlined as a CTE, so it costs nothing to keep the
    pivot in one place instead of repeating eleven CASE expressions.
*/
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
from {{ ref('fact_dp05_estimate') }}
where geo_id = '0100000US'
group by survey_year
