/*
    Grain: one row per survey_year x geography x measure.

    Typed values plus the uncertainty columns. ACS estimates are survey based,
    so every downstream "trend" should be read alongside its MOE; we keep
    90% bounds and the coefficient of variation right on the fact.
*/
with paths as (

    select *
    from {{ ref('int_dp05__label_paths') }}
    where not is_section_header

),

deduped as (

    -- A handful of rows are printed twice in the sheet: once as a child
    -- ("Total population > One race") and again as the universe header for the
    -- block below. Same path, same numbers (asserted in
    -- tests/singular/assert_repeated_rows_are_identical.sql); keep the first.
    select
        *,
        row_number() over (
            partition by survey_year, label_path
            order by source_row_number
        ) as occurrence
    from paths

),

typed as (

    select
        d.survey_year,
        d.geography_name,
        d.label_path,
        d.source_row_number,
        {{ parse_acs_number('d.estimate_raw') }} as estimate,
        {{ parse_acs_moe('d.moe_raw') }} as moe,
        {{ parse_acs_percent('d.percent_raw') }} as percent,
        {{ parse_acs_number('d.percent_moe_raw') }} as percent_moe,
        (d.moe_raw = '*****') as is_moe_controlled
    from deduped as d
    where d.occurrence = 1

)

select
    cast(t.survey_year as smallint) as survey_year,
    g.geo_id,
    m.measure_code,
    t.estimate,
    t.moe,
    t.percent,
    t.percent_moe,
    t.is_moe_controlled,
    t.estimate - t.moe as lower_bound_90,
    t.estimate + t.moe as upper_bound_90,
    -- CV = SE / estimate, with SE = MOE / 1.645 at 90% confidence.
    -- Census guidance: CV > 30% means "use with caution".
    {{ r4(safe_div('t.moe / 1.645', 't.estimate') ~ ' * 100') }} as cv_pct,
    t.source_row_number
from typed as t
inner join {{ ref('dim_measure') }} as m
    on m.label_path = t.label_path
inner join {{ ref('dim_geography') }} as g
    on g.geography_name = t.geography_name
