{% macro timeline(step) %}

{% if step=='month' %}
    {% set sql %}
        select date_trunc('month', current_date - interval '6 month')
    {% endset %}
    
    {% set result = run_query(sql) %}
    {% if result and result.rows %}
        {{ return(result.columns[0][0]) }}
    {% else %}
        {{ return('2023-01-01') }}
    {% endif %}

{% elif step=='year' %}
    {% set sql %}
        select date_trunc('year', current_date - interval '1 year')
    {% endset %}
    
    {% set result = run_query(sql) %}
    {% if result and result.rows %}
        {{ return(result.columns[0][0]) }}
    {% else %}
        {{ return('2022-01-01') }}
    {% endif %}
    
{% else %}
    {{ return(none) }}
{% endif %}

{% endmacro %}