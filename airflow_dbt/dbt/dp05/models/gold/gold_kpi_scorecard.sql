/*
    One row per year: the North Star and the supporting KPIs that explain it.

    North Star: persons_per_housing_unit (population / total housing units).
    It's the single DP05 number that ties the demographic side of the table to
    the housing side. Rising = people are being added faster than homes
    (crowding / affordability pressure); falling = supply is catching up.

    Dependency ratios use 18-64 as "working age" because that's the cut DP05
    publishes (UN convention is 15-64; numbers here will run a bit higher).
*/
with core as (

    select * from {{ ref('int_dp05__yearly_core') }}

),

ratios as (

    select
        survey_year,
        pop_total,
        housing_units,
        median_age,
        sex_ratio,
        cvap_total,
        {{ safe_div('pop_total', 'housing_units') }} as persons_per_housing_unit,
        age_18_plus - age_65_plus as working_age_18_64,
        {{ safe_div('age_under_18', 'age_18_plus - age_65_plus') }} * 100 as youth_dependency_ratio,
        {{ safe_div('age_65_plus', 'age_18_plus - age_65_plus') }} * 100 as old_age_dependency_ratio,
        {{ safe_div('age_under_18 + age_65_plus', 'age_18_plus - age_65_plus') }} * 100 as total_dependency_ratio,
        {{ safe_div('age_65_plus', 'age_under_18') }} * 100 as aging_index,
        {{ safe_div('hispanic_any_race', 'pop_total') }} * 100 as hispanic_share_pct,
        {{ safe_div('cvap_total', 'age_18_plus') }} * 100 as cvap_share_of_adults_pct,
        {{ safe_div('pop_total', 'lag(pop_total) over (order by survey_year)') }} * 100 - 100 as population_yoy_pct,
        {{ safe_div('housing_units', 'lag(housing_units) over (order by survey_year)') }} * 100 - 100 as housing_units_yoy_pct
    from core

)

select
    cast(r.survey_year as smallint) as survey_year,
    {{ r4('r.persons_per_housing_unit') }} as persons_per_housing_unit,
    {{ r4('r.persons_per_housing_unit - lag(r.persons_per_housing_unit) over (order by r.survey_year)') }} as persons_per_housing_unit_yoy_change,
    cast(r.pop_total as bigint) as total_population,
    {{ r4('r.population_yoy_pct') }} as population_yoy_pct,
    cast(r.housing_units as bigint) as total_housing_units,
    {{ r4('r.housing_units_yoy_pct') }} as housing_units_yoy_pct,
    {{ r4('r.median_age') }} as median_age,
    {{ r4('r.sex_ratio') }} as sex_ratio_males_per_100_females,
    cast(r.working_age_18_64 as bigint) as working_age_population_18_64,
    {{ r4('r.youth_dependency_ratio') }} as youth_dependency_ratio,
    {{ r4('r.old_age_dependency_ratio') }} as old_age_dependency_ratio,
    {{ r4('r.total_dependency_ratio') }} as total_dependency_ratio,
    {{ r4('r.aging_index') }} as aging_index,
    {{ r4('r.hispanic_share_pct') }} as hispanic_share_pct,
    d.diversity_index,
    cast(r.cvap_total as bigint) as citizen_voting_age_population,
    {{ r4('r.cvap_share_of_adults_pct') }} as cvap_share_of_adults_pct
from ratios as r
left join {{ ref('gold_diversity_index_trend') }} as d
    on d.survey_year = r.survey_year
