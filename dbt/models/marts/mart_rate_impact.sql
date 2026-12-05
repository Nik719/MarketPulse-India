-- Event study: how did bank and NBFC shares move in the 5 trading days before and after each
-- change in the RBI repo rate?
--   first_trading_day   first trading day on or after the change date (day 0)
--   return_5d_before    close of day -1 vs close of day -6      (the 5 days before day 0)
--   return_5d_after     close of day +4 vs close of day -1      (day 0 and the next 4 days)
-- Returns use split/bonus-adjusted closes. Trading days are counted per company, so a missing
-- bhavcopy day does not break the window. Nulls mean the price history does not reach that far.
with repo as (
    select
        obs_date                                                      as event_date,
        value                                                         as repo_rate_after,
        lag(value) over (order by obs_date)                           as repo_rate_before
    from {{ ref('fct_macro_indicators') }}
    where series_id = 'REPO_RATE'
),

changes as (
    select
        event_date,
        repo_rate_before,
        repo_rate_after,
        round(cast((repo_rate_after - repo_rate_before) * 100 as {{ dbt.type_float() }}), 2) as change_bps,
        case when repo_rate_after > repo_rate_before then 'hike' else 'cut' end as direction
    from repo
    where repo_rate_before is not null
      and repo_rate_after <> repo_rate_before
),

lenders as (
    select symbol as company_id, industry
    from {{ ref('stg_nifty50_companies') }}
    where sector = 'Financial Services'
      and industry in ('Private Sector Bank', 'Public Sector Bank', 'NBFC', 'Housing Finance')
),

prices as (
    select
        p.company_id,
        p.trade_date,
        p.adj_close,
        row_number() over (partition by p.company_id order by p.trade_date) as rn
    from {{ ref('fct_adjusted_prices') }} as p
    inner join lenders as l on p.company_id = l.company_id
),

day_zero as (
    select
        c.event_date,
        p.company_id,
        min(p.rn)         as rn0
    from changes as c
    -- day 0 must be within a week of the change: events before the price history are left out
    inner join prices as p
        on p.trade_date >= c.event_date
        and p.trade_date <= cast({{ dbt.dateadd('day', 7, 'c.event_date') }} as date)
    group by c.event_date, p.company_id
)

select
    c.event_date,
    z.company_id,
    l.industry,
    c.direction,
    c.change_bps,
    c.repo_rate_before,
    c.repo_rate_after,
    p0.trade_date                                                     as first_trading_day,
    pm1.adj_close / nullif(pm6.adj_close, 0) - 1                      as return_5d_before,
    p4.adj_close / nullif(pm1.adj_close, 0) - 1                       as return_5d_after
from changes as c
inner join day_zero as z on z.event_date = c.event_date
inner join lenders as l on l.company_id = z.company_id
inner join prices as p0 on p0.company_id = z.company_id and p0.rn = z.rn0
left join prices as pm1 on pm1.company_id = z.company_id and pm1.rn = z.rn0 - 1
left join prices as pm6 on pm6.company_id = z.company_id and pm6.rn = z.rn0 - 6
left join prices as p4 on p4.company_id = z.company_id and p4.rn = z.rn0 + 4
