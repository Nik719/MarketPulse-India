-- Pipeline 1 rule: a complete trading day has more than `min_equity_symbols_per_day`
-- equity symbols. Fewer means a truncated or wrong file was loaded.
select trade_date, count(*) as symbols
from {{ ref('stg_prices') }}
group by trade_date
having count(*) <= {{ var('min_equity_symbols_per_day') }}
