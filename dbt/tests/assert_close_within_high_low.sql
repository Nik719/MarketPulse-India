-- Pipeline 1 rule: close price lies between the day's low and high.
select trade_date, symbol, low_price, close_price, high_price
from {{ ref('stg_prices') }}
where close_price < low_price
   or close_price > high_price
   or low_price > high_price
