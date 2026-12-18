-- The composition chart in Power BI is 100%-stacked; if shares drift from 100
-- the groups no longer partition the population and the chart lies.
select survey_year, sum(share_pct) as total_share
from {{ ref('gold_race_ethnicity_trend') }}
group by survey_year
having abs(sum(share_pct) - 100) > 0.001
