{{ config(severity='warn') }}
-- Warn when a weekday inside the loaded range has no prices and is not a known holiday:
-- either a missed load or a holiday missing from seeds/nse_holidays.csv.
select date, iso_weekday
from {{ ref('dim_date') }}
where iso_weekday <= 5
  and not is_nse_holiday
  and not is_trading_day
  and date between (select min(trade_date) from {{ ref('stg_prices') }})
               and (select max(trade_date) from {{ ref('stg_prices') }})
