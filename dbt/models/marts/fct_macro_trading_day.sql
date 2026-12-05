-- Macro indicators aligned to trading days, so they join with daily prices.
-- For each trading day and series, take the latest observation that was ALREADY AVAILABLE on that
-- day (available_from <= day: no look-ahead) and carry it forward, but only while it is fresh:
-- a series with max_staleness_days stops being carried once the value is older than that, so a
-- missed CPI release shows up as missing data instead of a silently stale number.
-- Event series (repo rate) have no limit: the rate stays in force until it changes.
with trading_days as (
    select date_key, date as trade_date
    from {{ ref('dim_date') }}
    where is_trading_day
      and date <= (select max(trade_date) from {{ ref('fct_daily_prices') }})
),

ranked as (
    select
        d.date_key,
        d.trade_date,
        o.series_id,
        o.value,
        o.unit,
        o.frequency,
        o.base_year,
        o.obs_date,
        o.max_staleness_days,
        {{ dbt.datediff('o.period_end', 'd.trade_date', 'day') }} as days_stale,
        row_number() over (
            partition by d.trade_date, o.series_id
            order by o.obs_date desc, o.base_year desc
        ) as rn
    from trading_days as d
    inner join {{ ref('fct_macro_indicators') }} as o
        on o.available_from <= d.trade_date
)

select
    date_key,
    trade_date,
    series_id,
    value,
    unit,
    frequency,
    base_year,
    obs_date as observation_date,
    days_stale
from ranked
where rn = 1
  and (max_staleness_days is null or days_stale <= max_staleness_days)
