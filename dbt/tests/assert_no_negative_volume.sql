-- Pipeline 1 rule: volume and traded value are never negative.
select trade_date, symbol, volume, traded_value
from {{ ref('stg_prices') }}
where volume < 0 or traded_value < 0
