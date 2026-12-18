/*
    Simpson diversity index over the eight mutually exclusive Hispanic-origin x
    race groups (Hispanic of any race + seven non-Hispanic race groups).

      diversity_index = 1 - sum(p_i^2)
        = probability that two randomly chosen residents are in different groups.

    We use this set (not "race alone") because its groups partition the
    population exactly. That's asserted in assert_population_components_add_up.
    effective_number_of_groups (1 / sum p^2) reads more intuitively: "the
    population is as diverse as N equally sized groups".
*/
with groups as (

    select
        f.survey_year,
        f.measure_code,
        f.estimate
    from {{ ref('fact_dp05_estimate') }} as f
    inner join {{ ref('dim_measure') }} as m
        on m.measure_code = f.measure_code
    where m.analytic_group = 'ethnicity_exclusive'
      and f.geo_id = '0100000US'

),

shares as (

    select
        survey_year,
        measure_code,
        estimate,
        {{ safe_div('estimate', 'sum(estimate) over (partition by survey_year)') }} as share
    from groups

),

ranked as (

    select
        *,
        row_number() over (partition by survey_year order by share desc) as share_rank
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
    cast(group_count as integer) as group_count,
    cast(population_covered as bigint) as population_covered,
    {{ r4('diversity_index') }} as diversity_index,
    {{ r4('diversity_index - lag(diversity_index) over (order by survey_year)') }} as diversity_index_yoy_change,
    {{ r4('effective_number_of_groups') }} as effective_number_of_groups,
    largest_group_code,
    {{ r4('largest_group_share_pct') }} as largest_group_share_pct
from per_year
