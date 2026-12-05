-- A monthly series must have one observation for every month between its first and last.
-- Checked separately for each base year, since a rebased series starts its own run.
with spans as (
    select
        series_id,
        base_year,
        min(obs_date)           as first_month,
        max(obs_date)           as last_month,
        count(distinct obs_date) as months_present
    from {{ ref('stg_macro_series') }}
    where frequency = 'M'
    group by series_id, base_year
)

select
    series_id,
    base_year,
    first_month,
    last_month,
    months_present,
    {{ dbt.datediff('first_month', 'last_month', 'month') }} + 1 as months_expected
from spans
where months_present <> {{ dbt.datediff('first_month', 'last_month', 'month') }} + 1
