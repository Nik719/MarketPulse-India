-- Company dimension, SCD Type 2: one row per company VERSION. A new version starts when
-- the company's symbol or name changes (dated from NSE's symbol-change list or the seed)
-- or when its sector/industry changes (detected by the dim_company_snapshot).
-- Facts join on company_id and the date range, so each price row points at the version
-- that was valid on that day. company_id is the company's current symbol.
with companies as (
    select * from {{ ref('stg_nifty50_companies') }}
),

changes as (
    select c.symbol as company_id, sc.old_symbol, sc.old_name, sc.effective_date
    from {{ ref('stg_symbol_changes') }} as sc
    inner join companies as c on sc.new_symbol = c.symbol
),

-- symbol/name versions (one rename per company is supported)
name_versions as (
    select
        c.symbol                                   as company_id,
        c.symbol                                   as symbol,
        c.company_name                             as name,
        coalesce(ch.effective_date, {{ date_lit('1900-01-01') }}) as valid_from,
        {{ date_lit('9999-12-31') }}               as valid_to
    from companies as c
    left join changes as ch on ch.company_id = c.symbol

    union all

    select
        ch.company_id,
        ch.old_symbol,
        coalesce(ch.old_name, c.company_name),
        {{ date_lit('1900-01-01') }},
        ch.effective_date
    from changes as ch
    inner join companies as c on c.symbol = ch.company_id
),

-- sector/industry versions from the snapshot (the first version covers all earlier history)
sector_versions as (
    select
        company_id,
        sector,
        industry,
        case when row_number() over (partition by company_id order by dbt_valid_from) = 1
             then {{ date_lit('1900-01-01') }}
             else cast(dbt_valid_from as date) end                                   as sv_from,
        coalesce(cast(dbt_valid_to as date), {{ date_lit('9999-12-31') }})           as sv_to
    from {{ ref('dim_company_snapshot') }}
),

versions as (
    select
        n.company_id,
        n.symbol,
        n.name,
        s.sector,
        s.industry,
        greatest(n.valid_from, s.sv_from) as valid_from,
        least(n.valid_to, s.sv_to)        as valid_to
    from name_versions as n
    inner join sector_versions as s
        on n.company_id = s.company_id
       and s.sv_from < n.valid_to
       and s.sv_to > n.valid_from
),

latest_isin as (
    select company_id, isin
    from (
        select
            company_id,
            isin,
            row_number() over (partition by company_id order by trade_date desc) as rn
        from {{ ref('stg_prices') }}
    ) as ranked
    where rn = 1
),

sectors as (
    select sector_key, sector_name from {{ ref('dim_sector') }}
)

select
    {{ dbt.hash(dbt.concat(['v.company_id', "'|'", "cast(v.valid_from as " ~ dbt.type_string() ~ ")"])) }} as company_key,
    v.company_id,
    v.symbol,
    i.isin,
    v.name,
    v.sector,
    s.sector_key,
    v.industry,
    c.nifty_member_from,
    c.nifty_member_to,
    c.is_current_nifty50,
    v.valid_from,
    v.valid_to,
    v.valid_to = {{ date_lit('9999-12-31') }} as is_current
from versions as v
inner join companies as c on v.company_id = c.symbol
left join latest_isin as i on v.company_id = i.company_id
left join sectors as s on v.sector = s.sector_name
where v.valid_from < v.valid_to
