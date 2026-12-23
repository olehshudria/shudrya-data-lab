{% macro days_between(start_date, end_date) %}
    ({{ end_date }} - {{ start_date }})
{% endmacro %}