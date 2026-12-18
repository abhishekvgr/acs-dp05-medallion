-- Rows printed twice in the sheet (e.g. "One race") must carry the same
-- estimate, otherwise keeping the first occurrence in the fact would be wrong.
select survey_year, label_path, count(distinct estimate_raw) as distinct_estimates
from {{ ref('int_dp05__label_paths') }}
where not is_section_header
group by survey_year, label_path
having count(distinct estimate_raw) > 1
