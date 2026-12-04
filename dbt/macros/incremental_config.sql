{#- Incremental settings that differ by warehouse:
    BigQuery replaces whole date partitions (cheap, idempotent);
    DuckDB deletes and re-inserts the matching keys. -#}
{% macro price_incremental_strategy() -%}
    {{ return('insert_overwrite' if target.type == 'bigquery' else 'delete+insert') }}
{%- endmacro %}
