-- The fact table inner-joins to dim_measure. This test makes sure that join
-- never silently drops a row: a new Census label must be added to
-- source/reference/dp05_measure_catalog.csv before it can flow to Gold.
select p.survey_year, p.label_path
from {{ ref('int_dp05__label_paths') }} as p
left join {{ ref('dim_measure') }} as m
    on m.label_path = p.label_path
where not p.is_section_header
  and m.measure_code is null
