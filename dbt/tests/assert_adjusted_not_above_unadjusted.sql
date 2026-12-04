-- Splits and bonus issues only ever lower earlier prices (factor <= 1). A company with a
-- reverse split (factor > 1) is excluded because its older prices legitimately go up.
select company_key, trade_date, close, adj_close
from {{ ref('fct_adjusted_prices') }}
where adj_close > close * 1.000001
  and company_id not in (
      select company_id from {{ ref('stg_adjustment_events') }} where adjustment_factor > 1
  )
