-- Latest version of every macro observation, with catalogue metadata and the first date the
-- value was publicly available (period end + the series' usual release lag).
-- Revisions are separate rows in raw (a new file); here the latest revision wins.
with source as (
    select * from {{ source('raw', 'macro_series') }}
),

ranked as (
    select
        *,
        row_number() over (
            partition by series_id, obs_date, base_year
            order by revision_date desc, _loaded_at desc
        ) as rn
    from source
),

latest as (
    select * from ranked where rn = 1
),

catalog as (
    select
        series_id,
        description,
        cast(publication_lag_days as {{ dbt.type_int() }})                 as publication_lag_days,
        cast(max_staleness_days as {{ dbt.type_int() }})                   as max_staleness_days,
        cast(min_value as {{ dbt.type_float() }})                          as min_value,
        cast(max_value as {{ dbt.type_float() }})                          as max_value,
        lower(cast(needs_base_year as {{ dbt.type_string() }})) = 'true'   as needs_base_year
    from {{ ref('macro_series_catalog') }}
),

with_period as (
    select
        l.*,
        case l.frequency
            when 'M' then cast({{ dbt.dateadd('day', -1, dbt.dateadd('month', 1, 'l.obs_date')) }} as date)
            when 'Q' then cast({{ dbt.dateadd('day', -1, dbt.dateadd('month', 3, 'l.obs_date')) }} as date)
            else l.obs_date
        end as period_end
    from latest as l
)

select
    w.series_id,
    c.description,
    w.obs_date,
    w.period_end,
    w.value,
    w.unit,
    w.frequency,
    w.base_year,
    w.revision_date,
    w.source,
    cast({{ dbt.dateadd('day', 'coalesce(c.publication_lag_days, 0)', 'w.period_end') }} as date) as available_from,
    c.max_staleness_days,
    c.min_value,
    c.max_value,
    c.needs_base_year,
    w._loaded_at as loaded_at
from with_period as w
left join catalog as c on w.series_id = c.series_id
