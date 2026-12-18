/*
    Rebuild the row hierarchy from Excel indentation.

    The sheet is a pre-order walk of a tree: each row's parent is the closest
    row above it with indent = (its indent - 1). So for every level k we keep a
    running max of "row number of the last row seen at level k". For a row at
    indent n, those running maxes for k < n point exactly at its ancestors.

    Running max works because row numbers only increase within a sheet. It's
    portable too (no IGNORE NULLS, no recursive CTE), so Fabric and Databricks
    use the identical query.

    DP05 never goes deeper than indent 4 (tested in schema.yml). If it ever
    does, add a level5 column; the not_null test on label_path won't catch it,
    but the accepted_range test on indent_level will.
*/
with rows as (

    select * from {{ ref('stg_dp05__rows') }}

),

ancestors as (

    select
        rows.*,
        max(case when indent_level = 0 then source_row_number end) over w as level0_row,
        max(case when indent_level = 1 then source_row_number end) over w as level1_row,
        max(case when indent_level = 2 then source_row_number end) over w as level2_row,
        max(case when indent_level = 3 then source_row_number end) over w as level3_row
    from rows
    window w as (
        partition by survey_year
        order by source_row_number
        rows between unbounded preceding and current row
    )

)

select
    a.survey_year,
    a.dataset_id,
    a.source_file,
    a.geography_name,
    a.source_row_number,
    a.indent_level,
    a.label_raw,
    -- concat_ws skips NULLs, so levels at or below the row's own indent drop out.
    concat_ws(' > ',
        case when a.indent_level > 0 then l0.label_raw end,
        case when a.indent_level > 1 then l1.label_raw end,
        case when a.indent_level > 2 then l2.label_raw end,
        case when a.indent_level > 3 then l3.label_raw end,
        a.label_raw
    ) as label_path,
    a.estimate_raw,
    a.moe_raw,
    a.percent_raw,
    a.percent_moe_raw,
    -- Section headers ("SEX AND AGE", "RACE") have no values; they only exist
    -- to give their children a path prefix.
    (a.estimate_raw is null) as is_section_header
from ancestors as a
left join rows as l0 on l0.survey_year = a.survey_year and l0.source_row_number = a.level0_row
left join rows as l1 on l1.survey_year = a.survey_year and l1.source_row_number = a.level1_row
left join rows as l2 on l2.survey_year = a.survey_year and l2.source_row_number = a.level2_row
left join rows as l3 on l3.survey_year = a.survey_year and l3.source_row_number = a.level3_row
