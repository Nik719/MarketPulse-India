-- Daily P/E per company: close price / trailing-twelve-month EPS.
-- TTM EPS = sum of the last four consecutive quarters. Each TTM value is used only
-- from the date the results were due (available_from), so there is no look-ahead.
-- Note: until Pipeline 3 adds split/bonus adjustment, P/E around a split can be off.
with q as (
    select company_key, symbol, period_end, available_from, eps
    from {{ ref('fct_quarterly_financials') }}
),

ttm as (
    select
        company_key,
        period_end,
        available_from,
        sum(eps) over w4                                      as ttm_eps,
        count(*) over w4                                      as quarters_in_window,
        min(period_end) over w4                               as window_first_end
    from q
    window w4 as (partition by company_key order by period_end rows between 3 preceding and current row)
),

ttm_valid as (
    select
        company_key,
        period_end,
        available_from,
        ttm_eps,
        lead(available_from) over (partition by company_key order by period_end) as next_available_from
    from ttm
    where quarters_in_window = 4
      and {{ dbt.datediff('window_first_end', 'period_end', 'day') }} between 260 and 290
),

prices as (
    select date_key, company_key, trade_date, symbol, close
    from {{ ref('fct_daily_prices') }}
)

select
    p.date_key,
    p.company_key,
    p.trade_date,
    p.symbol,
    p.close,
    t.ttm_eps,
    t.period_end                                              as eps_period_end,
    case when t.ttm_eps > 0 then p.close / t.ttm_eps end      as pe_ratio,
    t.ttm_eps / nullif(p.close, 0)                            as earnings_yield
from prices as p
inner join ttm_valid as t
    on p.company_key = t.company_key
   and p.trade_date >= t.available_from
   and (t.next_available_from is null or p.trade_date < t.next_available_from)
