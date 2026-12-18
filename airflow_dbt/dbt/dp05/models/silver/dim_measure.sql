/*
    Measure dimension = the shared catalog plus a couple of derived flags.
    measure_code is a readable natural key (POP_TOTAL, NH_ASIAN, ...). We skip
    integer surrogates deliberately: they'd be assigned differently by each of
    the three stacks and break the "identical gold" contract.
*/
select
    measure_code,
    label_path,
    measure_label,
    display_label,
    section,
    nullif(parent_measure_code, '') as parent_measure_code,
    hierarchy_level,
    measure_type,
    unit,
    analytic_group,
    age_min,
    age_max,
    sort_order,
    first_available_year,
    (first_available_year > {{ var('dp05_survey_years') | min }}) as is_new_since_base_year
from {{ ref('dp05_measure_catalog') }}
