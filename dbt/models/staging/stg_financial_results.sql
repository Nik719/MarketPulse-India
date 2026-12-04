-- Parsed quarterly result filings, typed, with every version of a restated result.
-- version_rank = 1 is the latest filing for that company, quarter and basis.
with source as (
    select * from {{ source('raw', 'financial_results') }}
),

symbol_changes as (
    select old_symbol, new_symbol from {{ ref('stg_symbol_changes') }}
),

typed as (
    select
        s.file_sha256,
        coalesce(sc.new_symbol, upper(s.symbol))                   as symbol,
        s.company_name,
        s.period_start,
        s.period_end,
        coalesce(s.is_consolidated, false)                         as is_consolidated,
        s.is_audited,
        s.template,
        s.revenue,
        s.revenue_element,
        s.net_profit,
        coalesce(s.net_profit_owners, s.net_profit)                as net_profit_attributable,
        s.eps_basic,
        s.eps_diluted,
        s.total_debt,
        s.shares_outstanding,
        s.source,
        s.warnings,
        s._loaded_at                                               as loaded_at
    from source as s
    left join symbol_changes as sc on upper(s.symbol) = sc.old_symbol
    where {{ dbt.datediff('s.period_start', 's.period_end', 'day') }} between 80 and 100
)

select
    *,
    row_number() over (
        partition by symbol, period_end, is_consolidated
        order by loaded_at desc, file_sha256
    )                                                              as version_rank,
    count(*) over (partition by symbol, period_end, is_consolidated) as versions
from typed
