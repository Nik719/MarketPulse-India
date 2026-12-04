{#- Integer surrogate key YYYYMMDD for a date expression (portable across BigQuery and DuckDB). -#}
{% macro date_key(date_expr) -%}
    cast(extract(year from {{ date_expr }}) * 10000
         + extract(month from {{ date_expr }}) * 100
         + extract(day from {{ date_expr }}) as {{ dbt.type_int() }})
{%- endmacro %}

{#- ISO weekday 1 = Monday ... 7 = Sunday, computed from a known Monday so it is
    the same on every warehouse (BigQuery and DuckDB number weekdays differently). -#}
{% macro iso_weekday(date_expr) -%}
    (mod({{ dbt.datediff("cast('2000-01-03' as date)", date_expr, 'day') }}, 7) + 1)
{%- endmacro %}

{#- Date literal that works on both adapters. -#}
{% macro date_lit(value) -%}
    cast('{{ value }}' as date)
{%- endmacro %}
