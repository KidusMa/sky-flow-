{# Resolve a silver table to the Parquet or the Delta Lake source, following storage.table_format
   (exported to dbt as SKYFLOW_TABLE_FORMAT by skyflow.warehouse.dbt_runner). #}
{% macro silver_source(table) -%}
    {%- if env_var('SKYFLOW_TABLE_FORMAT', 'parquet') == 'delta' -%}
        {{ source('silver_delta', table) }}
    {%- else -%}
        {{ source('silver', table) }}
    {%- endif -%}
{%- endmacro %}
