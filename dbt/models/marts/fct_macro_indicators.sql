-- Every macro observation in one long table: one row per series, period and base year.
-- obs_date is the exact date for daily and event series, the first day of the month for
-- monthly series and the first day of the quarter for quarterly series.
-- available_from is when the number could first be known (no look-ahead).
select
    {{ date_key('obs_date') }} as date_key,
    series_id,
    obs_date,
    period_end,
    value,
    unit,
    frequency,
    base_year,
    available_from,
    revision_date,
    source,
    max_staleness_days
from {{ ref('stg_macro_series') }}
