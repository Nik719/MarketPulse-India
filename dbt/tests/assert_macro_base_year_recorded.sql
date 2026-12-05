-- CPI, IIP and GDP rows must carry the base year of their series version.
select series_id, obs_date
from {{ ref('stg_macro_series') }}
where needs_base_year and base_year is null
