{#-
    Bronze is one table per vintage (bronze.dp05_acs1y_<year>). This stitches
    them back together for Silver, driven by var('dp05_survey_years') so adding
    a year is a one-line change.
-#}
{% macro union_bronze_years(columns) -%}
    {%- for year in var('dp05_survey_years') %}
    select
        {{ columns | join(',\n        ') }}
    from {{ source('bronze', 'dp05_acs1y_' ~ year) }}
    {% if not loop.last %}union all{% endif %}
    {%- endfor %}
{%- endmacro %}
