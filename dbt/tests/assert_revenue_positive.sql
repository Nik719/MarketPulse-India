-- Pipeline 2 rule: revenue is greater than zero.
select company_key, symbol, fiscal_quarter, revenue
from {{ ref('fct_quarterly_financials') }}
where revenue is null or revenue <= 0
