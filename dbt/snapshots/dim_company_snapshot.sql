{#- SCD Type 2 change log of company sector and industry. Each `dbt build` compares the
    current attributes with the stored ones; when something changed, the old row is closed
    (dbt_valid_to) and a new row opens. dim_company combines this with the symbol/name
    history to produce its valid_from / valid_to versions. -#}
{% snapshot dim_company_snapshot %}

{{
    config(
        target_schema='marts',
        unique_key='company_id',
        strategy='check',
        check_cols=['sector', 'industry']
    )
}}

select company_id, symbol, name, sector, industry
from {{ ref('stg_company_current') }}

{% endsnapshot %}
