{#-
    Numeric conventions shared with the Spark stacks (see contracts/gold_contract.yml):
      * ratios are computed in double precision, then
      * rounded half-up to 4 decimals and stored as numeric(18,4).
    Doing the arithmetic in doubles on both engines (instead of Postgres numeric
    vs Spark decimal, which have different scale-propagation rules) is what
    keeps the Gold outputs identical across stacks.
-#}

{% macro safe_div(numerator, denominator) -%}
    (cast({{ numerator }} as double precision) / nullif(cast({{ denominator }} as double precision), 0))
{%- endmacro %}

{% macro r4(expression) -%}
    cast(round(cast({{ expression }} as numeric), 4) as numeric(18, 4))
{%- endmacro %}

{#- Compound annual growth rate, in percent. NULL for the base year itself. -#}
{% macro cagr_pct(current_value, base_value, years_elapsed) -%}
    case
        when {{ years_elapsed }} > 0
            then (power({{ safe_div(current_value, base_value) }}, 1.0 / cast({{ years_elapsed }} as double precision)) - 1) * 100
    end
{%- endmacro %}
