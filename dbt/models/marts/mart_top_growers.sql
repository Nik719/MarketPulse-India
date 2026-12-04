-- Nifty 50 companies ranked by year-on-year revenue growth, per fiscal quarter
-- (same quarter of the previous fiscal year). is_latest_quarter marks each
-- company's most recent reported quarter.
with q as (
    select * from {{ ref('fct_quarterly_financials') }}
),

yoy as (
    select
        cur.company_key,
        cur.symbol,
        cur.fiscal_year,
        cur.fiscal_quarter,
        cur.period_end,
        cur.basis,
        cur.revenue_crore,
        prev.revenue_crore                                         as revenue_crore_prev_year,
        cur.revenue / nullif(prev.revenue, 0) - 1                  as revenue_yoy_growth,
        cur.net_profit / nullif(prev.net_profit, 0) - 1            as net_profit_yoy_growth,
        cur.eps
    from q as cur
    inner join q as prev
        on cur.company_key = prev.company_key
       and cur.fiscal_quarter_number = prev.fiscal_quarter_number
       and cur.fiscal_year = prev.fiscal_year + 1
)

select
    *,
    rank() over (partition by fiscal_quarter order by revenue_yoy_growth desc) as revenue_growth_rank,
    period_end = max(period_end) over (partition by company_key)               as is_latest_quarter
from yoy
