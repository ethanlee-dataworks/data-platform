{#
  Limit a model to the days this run replaces: var "ymd" and the `lookback` days before it.
  The first build and --full-refresh take every day.
#}
{% macro run_days(column, lookback=0) -%}
    {% if is_incremental() -%}
        {{ column }} between date '{{ var("ymd") }}' - {{ lookback }} and date '{{ var("ymd") }}'
    {%- else -%}
        true
    {%- endif %}
{%- endmacro %}
