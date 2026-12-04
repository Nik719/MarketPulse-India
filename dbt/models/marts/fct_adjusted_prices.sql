{{
    config(
        partition_by=({'field': 'trade_date', 'data_type': 'date', 'granularity': 'day'}
                      if target.type == 'bigquery' else none),
        cluster_by=(['company_key'] if target.type == 'bigquery' else none)
    )
}}

-- Split- and bonus-adjusted daily prices, so charts show no false crashes.
-- A price is multiplied by the factors of every event whose ex-date is AFTER its trade date
-- (the ex-date itself is already trading at the new price). Volume is divided by the same
-- factor. The product of factors is computed as exp(sum(ln(factor))), which works on both
-- BigQuery and DuckDB. Rebuilt in full because a new event changes every earlier day.
with prices as (
    select date_key, company_key, company_id, symbol, trade_date, open, high, low, close, volume
    from {{ ref('fct_daily_prices') }}
),

factors as (
    select
        p.company_key,
        p.trade_date,
        exp(sum(ln(e.adjustment_factor))) as adjustment_factor,
        count(*)                          as events_applied
    from prices as p
    inner join {{ ref('stg_adjustment_events') }} as e
        on e.company_id = p.company_id
       and e.ex_date > p.trade_date
    group by p.company_key, p.trade_date
)

select
    p.date_key,
    p.company_key,
    p.company_id,
    p.symbol,
    p.trade_date,
    coalesce(f.adjustment_factor, 1.0)                   as adjustment_factor,
    coalesce(f.events_applied, 0)                        as events_applied,
    p.open                                               as open,
    p.high                                               as high,
    p.low                                                as low,
    p.close                                              as close,
    p.open  * coalesce(f.adjustment_factor, 1.0)         as adj_open,
    p.high  * coalesce(f.adjustment_factor, 1.0)         as adj_high,
    p.low   * coalesce(f.adjustment_factor, 1.0)         as adj_low,
    p.close * coalesce(f.adjustment_factor, 1.0)         as adj_close,
    p.volume / coalesce(f.adjustment_factor, 1.0)        as adj_volume
from prices as p
left join factors as f
    on p.company_key = f.company_key
   and p.trade_date = f.trade_date
