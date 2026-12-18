{#-
    Helpers for turning data.census.gov display strings into numbers.

    The export is formatted for humans: "341,784,859", "±41,340", "49.1%".
    Special codes we have to respect (see the Information sheet, "Symbols"):
        (X)    not applicable                       -> NULL
        *****  estimate is controlled; MOE is zero  -> 0 (MOE only)
        N, -, **, ***, median-/median+              -> NULL (none occur nationally,
                                                      but state/county pulls have them)
    Anything that isn't a clean number after stripping separators becomes NULL
    rather than failing the cast. A downstream not_null test catches surprises.
-#}

{% macro parse_acs_number(column) -%}
    case
        when regexp_replace({{ column }}, '[,±%+ ]', '', 'g') ~ '^-?[0-9]+(\.[0-9]+)?$'
            then cast(regexp_replace({{ column }}, '[,±%+ ]', '', 'g') as numeric(20, 4))
    end
{%- endmacro %}

{% macro parse_acs_moe(column) -%}
    case
        when {{ column }} = '*****' then cast(0 as numeric(20, 4))
        else {{ parse_acs_number(column) }}
    end
{%- endmacro %}

{#- The Percent column carries the *count* on universe rows (e.g. Total population),
    so only trust it when Census actually rendered a percentage. -#}
{% macro parse_acs_percent(column) -%}
    case when right({{ column }}, 1) = '%' then {{ parse_acs_number(column) }} end
{%- endmacro %}
