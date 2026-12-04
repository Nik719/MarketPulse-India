{{ config(severity='warn') }}
-- Pipeline 2 rule: EPS is roughly net profit / shares outstanding. Flags differences above 5%
-- (share buybacks, weighted share counts and preference dividends cause small gaps).
select company_key, symbol, fiscal_quarter, eps, implied_eps, eps_check_diff_pct
from {{ ref('fct_quarterly_financials') }}
where eps_check_diff_pct > 0.05
