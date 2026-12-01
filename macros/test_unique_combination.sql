{# Test genérico propio (equivale a dbt_utils.unique_combination_of_columns) para no depender de paquetes. #}
{% test dbt_utils_free_unique_combination(model, columns) %}
select {{ columns | join(', ') }}, count(*) as n
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1
{% endtest %}
