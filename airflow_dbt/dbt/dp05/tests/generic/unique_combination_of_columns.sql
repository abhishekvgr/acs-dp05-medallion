{#- Small stand-in for dbt_utils.unique_combination_of_columns so the project
    has no package dependencies (keeps CI and the Airflow image offline-friendly). -#}
{% test unique_combination_of_columns(model, combination_of_columns) %}
select {{ combination_of_columns | join(', ') }}, count(*) as n
from {{ model }}
group by {{ combination_of_columns | join(', ') }}
having count(*) > 1
{% endtest %}
