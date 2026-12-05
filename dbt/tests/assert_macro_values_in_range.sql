-- Every observation must sit inside the series' allowed range from macro_series_catalog.csv
-- (for example the repo rate between 0% and 15%).
select series_id, obs_date, value, min_value, max_value
from {{ ref('stg_macro_series') }}
where value < min_value or value > max_value
