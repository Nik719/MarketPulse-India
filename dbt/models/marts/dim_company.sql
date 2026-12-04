-- Company dimension, version 1: one current row per Nifty 50 company (past and present).
-- It already has the SCD Type 2 columns (valid_from / valid_to / is_current); Pipeline 3
-- swaps the source for the dim_company snapshot so name, symbol and sector changes open new rows.
with companies as (
    select * from {{ ref('stg_nifty50_companies') }}
),

latest_isin as (
    select symbol, isin
    from (
        select
            symbol,
            isin,
            row_number() over (partition by symbol order by trade_date desc) as rn
        from {{ ref('stg_prices') }}
    ) as ranked
    where rn = 1
),

sectors as (
    select sector_key, sector_name from {{ ref('dim_sector') }}
)

select
    {{ dbt.hash(dbt.concat(['c.symbol', "'|'", "'1900-01-01'"])) }} as company_key,
    c.symbol,
    i.isin,
    c.company_name                    as name,
    c.sector,
    s.sector_key,
    c.industry,
    c.nifty_member_from,
    c.nifty_member_to,
    c.is_current_nifty50,
    {{ date_lit('1900-01-01') }}      as valid_from,
    {{ date_lit('9999-12-31') }}      as valid_to,
    true                              as is_current
from companies as c
left join latest_isin as i on c.symbol = i.symbol
left join sectors as s on c.sector = s.sector_name
