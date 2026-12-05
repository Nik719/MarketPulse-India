-- Daily sentiment beside the NEXT trading day's return (split/bonus-adjusted), to ask whether
-- headlines lead prices. News on a weekend or holiday is paired with the next trading day.
-- Returns come from fct_adjusted_prices so a split does not look like a crash.
with returns as (
    select
        company_id,
        trade_date,
        adj_close / nullif(lag(adj_close) over (partition by company_id order by trade_date), 0) - 1 as adj_return
    from {{ ref('fct_adjusted_prices') }}
),

sentiment as (
    select * from {{ ref('fct_news_sentiment_daily') }} where headline_count > 0
),

paired as (
    select
        s.company_id,
        s.news_date,
        r.trade_date as next_trading_date,
        r.adj_return as next_day_return,
        row_number() over (partition by s.company_id, s.news_date order by r.trade_date) as rn
    from sentiment as s
    inner join returns as r
        on r.company_id = s.company_id
       and r.trade_date > s.news_date
)

select
    s.news_date,
    s.company_id,
    s.symbol,
    s.headline_count,
    s.avg_sentiment,
    s.positive_count,
    s.negative_count,
    p.next_trading_date,
    p.next_day_return,
    sr.adj_return as same_day_return
from sentiment as s
left join paired as p
    on p.company_id = s.company_id and p.news_date = s.news_date and p.rn = 1
left join returns as sr
    on sr.company_id = s.company_id and sr.trade_date = s.news_date
