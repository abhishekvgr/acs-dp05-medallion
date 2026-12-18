/*
    One row per ACS vintage loaded. Carries lineage (file + hash) and the
    comparability flags analysts need before putting two years side by side.
*/
with vintages as (

    select
        survey_year,
        min(dataset_id) as dataset_id,
        min(source_file) as source_file,
        min(file_sha256) as file_sha256,
        count(*) as source_row_count
    from {{ ref('stg_dp05__rows') }}
    group by survey_year

)

select
    cast(survey_year as smallint) as survey_year,
    dataset_id,
    'ACS 1-Year Estimates Data Profiles' as product,
    'DP05' as table_id,
    source_file,
    file_sha256,
    cast(source_row_count as integer) as source_row_count,
    cast(lag(survey_year) over (order by survey_year) as smallint) as prior_survey_year,
    -- Census started tabulating detailed White / Black / Some Other Race groups
    -- from the race question in 2024. Those groups are NULL for 2023 and
    -- year-over-year growth for them starts in 2025.
    (survey_year >= 2024) as has_detailed_white_black_groups
from vintages
