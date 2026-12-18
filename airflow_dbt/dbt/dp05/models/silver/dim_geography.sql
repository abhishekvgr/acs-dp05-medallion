/*
    Only the nation today, but keyed on the Census GEO_ID so state/county
    pulls slot in without remodelling the fact table.
*/
with observed as (

    select distinct geography_name
    from {{ ref('stg_dp05__rows') }}

)

select
    codes.geo_id,
    observed.geography_name,
    codes.summary_level,
    codes.summary_level_name
from observed
inner join {{ ref('geography_codes') }} as codes
    on codes.geography_name = observed.geography_name
