-- Equity prices from the NSE bhavcopy: renamed, typed, equities only, one row per symbol per day.
with source as (
    select * from {{ source('raw', 'nse_bhavcopy') }}
),

equities as (
    select
        trade_date,
        upper("TckrSymb")                                        as source_symbol,
        "ISIN"                                                   as isin,
        "SctySrs"                                                as series,
        "FinInstrmNm"                                            as instrument_name,
        cast("OpnPric"          as {{ dbt.type_float() }})       as open_price,
        cast("HghPric"          as {{ dbt.type_float() }})       as high_price,
        cast("LwPric"           as {{ dbt.type_float() }})       as low_price,
        cast("ClsPric"          as {{ dbt.type_float() }})       as close_price,
        cast("LastPric"         as {{ dbt.type_float() }})       as last_price,
        cast("PrvsClsgPric"     as {{ dbt.type_float() }})       as prev_close_price,
        cast(cast("TtlTradgVol" as {{ dbt.type_float() }}) as {{ dbt.type_bigint() }}) as volume,
        cast("TtlTrfVal"        as {{ dbt.type_float() }})       as traded_value,
        cast(cast("TtlNbOfTxsExctd" as {{ dbt.type_float() }}) as {{ dbt.type_bigint() }}) as num_trades,
        _source_format                                           as source_format,
        _loaded_at                                               as loaded_at,
        row_number() over (
            partition by trade_date, upper("TckrSymb")
            order by _loaded_at desc
        )                                                        as rn
    from source
    where "FinInstrmTp" = 'STK'
      and "SctySrs" = 'EQ'
),

symbol_changes as (
    select old_symbol, new_symbol from {{ ref('stg_symbol_changes') }}
)

select
    e.trade_date,
    coalesce(sc.new_symbol, e.source_symbol) as symbol,
    coalesce(sc.new_symbol, e.source_symbol) as company_id,
    e.source_symbol,
    e.isin,
    e.series,
    e.instrument_name,
    e.open_price,
    e.high_price,
    e.low_price,
    e.close_price,
    e.last_price,
    e.prev_close_price,
    e.volume,
    e.traded_value,
    e.num_trades,
    e.source_format,
    e.loaded_at
from equities as e
left join symbol_changes as sc
    on e.source_symbol = sc.old_symbol
where e.rn = 1
