/*
    Citizen voting-age population (CVAP) vs all adults. The gap between the two
    is a rough proxy for adult non-citizens, useful context for growth figures
    that are driven by immigration.
*/
with core as (

    select * from {{ ref('int_dp05__yearly_core') }}

)

select
    cast(survey_year as smallint) as survey_year,
    cast(cvap_total as bigint) as cvap_total,
    cast(cvap_male as bigint) as cvap_male,
    cast(cvap_female as bigint) as cvap_female,
    cast(age_18_plus as bigint) as adult_population_18_plus,
    cast(age_18_plus - cvap_total as bigint) as non_citizen_adults_est,
    {{ r4(safe_div('cvap_total', 'age_18_plus') ~ ' * 100') }} as cvap_share_of_adults_pct,
    {{ r4(safe_div('cvap_female', 'cvap_total') ~ ' * 100') }} as cvap_female_share_pct,
    cast(cvap_total - lag(cvap_total) over (order by survey_year) as bigint) as cvap_yoy_change,
    {{ r4(safe_div('cvap_total - lag(cvap_total) over (order by survey_year)', 'lag(cvap_total) over (order by survey_year)') ~ ' * 100') }} as cvap_yoy_pct
from core
