-- One row per calendar day. A day is a trading day when prices were loaded for it;
-- for dates after the latest load (or before data exists) the NSE calendar decides.
with spine as (
    {{ dbt.date_spine(
        datepart="day",
        start_date=date_lit(var('calendar_start')),
        end_date=dbt.dateadd('day', 1, date_lit(var('calendar_end')))
    ) }}
),

days as (
    select cast(date_day as date) as calendar_date from spine
),

holidays as (
    select holiday_date, description from {{ ref('nse_holidays') }}
),

price_days as (
    select trade_date, count(*) as symbols_loaded
    from {{ ref('stg_prices') }}
    group by trade_date
),

loaded_range as (
    select min(trade_date) as first_loaded, max(trade_date) as last_loaded from price_days
),

enriched as (
    select
        d.calendar_date,
        extract(year from d.calendar_date)                    as calendar_year,
        extract(month from d.calendar_date)                   as calendar_month,
        extract(quarter from d.calendar_date)                 as calendar_quarter,
        {{ iso_weekday('d.calendar_date') }}                  as iso_weekday,
        h.holiday_date is not null                            as is_nse_holiday,
        h.description                                         as holiday_name,
        p.trade_date is not null                              as has_price_data,
        d.calendar_date between r.first_loaded and r.last_loaded as in_loaded_range
    from days as d
    left join holidays as h on d.calendar_date = h.holiday_date
    left join price_days as p on d.calendar_date = p.trade_date
    cross join loaded_range as r
)

select
    {{ date_key('calendar_date') }}                            as date_key,
    calendar_date                                              as date,
    calendar_year,
    calendar_month,
    calendar_quarter,
    iso_weekday,
    iso_weekday >= 6                                           as is_weekend,
    is_nse_holiday,
    holiday_name,
    case
        when coalesce(in_loaded_range, false) then has_price_data
        else iso_weekday <= 5 and not is_nse_holiday
    end                                                        as is_trading_day,
    -- Indian fiscal year runs April to March; FY2025 = Apr 2024 .. Mar 2025
    case when calendar_month >= 4 then calendar_year + 1 else calendar_year end as fiscal_year,
    case
        when calendar_month between 4 and 6 then 1
        when calendar_month between 7 and 9 then 2
        when calendar_month between 10 and 12 then 3
        else 4
    end                                                        as fiscal_quarter_number,
    concat(
        'FY',
        cast(case when calendar_month >= 4 then calendar_year + 1 else calendar_year end as {{ dbt.type_string() }}),
        '-Q',
        cast(case
            when calendar_month between 4 and 6 then 1
            when calendar_month between 7 and 9 then 2
            when calendar_month between 10 and 12 then 3
            else 4
        end as {{ dbt.type_string() }})
    )                                                          as fiscal_quarter
from enriched
