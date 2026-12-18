{#-
    Use the configured schema verbatim (silver / gold) instead of dbt's default
    "<target_schema>_<custom_schema>". The medallion schema names are part of
    the contract with Power BI and the other two stacks, so they must not drift
    per target.
-#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
