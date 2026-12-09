{# Integer key of the UTC hour, e.g. 2026120314 for 2026-12-03 14:xx. #}
{% macro time_key(ts) -%}
    cast(strftime(date_trunc('hour', {{ ts }}), '%Y%m%d%H') as integer)
{%- endmacro %}
