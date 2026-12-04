{{
    config(
        materialized='incremental',
        incremental_strategy=price_incremental_strategy(),
        unique_key=(none if target.type == 'bigquery' else ['date_key', 'company_key']),
        partition_by=({'field': 'trade_date', 'data_type': 'date', 'granularity': 'day'}
                      if target.type == 'bigquery' else none),
        cluster_by=(['company_key'] if target.type == 'bigquery' else none),
        on_schema_change='append_new_columns'
    )
}}

-- One row per Nifty 50 company (current or former) per trading day.
-- Incremental: each run reprocesses the last `price_lookback_days` days so reruns and
-- late or corrected bhavcopy files replace their dates instead of duplicating them.
with prices as (
    select * from {{ ref('stg_prices') }}
    {% if is_incremental() %}
    where trade_date >= (
        select {{ dbt.dateadd('day', -1 * var('price_lookback_days'), 'max(trade_date)') }}
        from {{ this }}
    )
    {% endif %}
),

companies as (
    select company_key, company_id, symbol, nifty_member_from, nifty_member_to, valid_from, valid_to
    from {{ ref('dim_company') }}
)

select
    {{ date_key('p.trade_date') }}                     as date_key,
    c.company_key,
    c.company_id,
    p.trade_date,
    c.symbol,
    p.open_price                                       as open,
    p.high_price                                       as high,
    p.low_price                                        as low,
    p.close_price                                      as close,
    p.prev_close_price                                 as prev_close,
    p.volume,
    p.traded_value,
    p.num_trades,
    case when p.prev_close_price > 0
         then p.close_price / p.prev_close_price - 1 end as daily_return,
    p.trade_date >= c.nifty_member_from
        and p.trade_date <= coalesce(c.nifty_member_to, {{ date_lit('9999-12-31') }})
                                                       as is_nifty50_member_on_date,
    p.loaded_at
from prices as p
inner join companies as c
    on p.company_id = c.company_id
   and p.trade_date >= c.valid_from
   and p.trade_date < c.valid_to
