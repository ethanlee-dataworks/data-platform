{% test in_range(model, column_name, min, max=none) %}
    select *
    from {{ model }}
    where {{ column_name }} < {{ min }}{% if max is not none %} or {{ column_name }} > {{ max }}{% endif %}

{% endtest %}
