-- Symbol changes (old symbol -> new symbol, effective date). NSE's symbol-change list from
-- raw.corporate_actions wins over the reference seed; the seed fills any gap.
with seed as (
    select old_symbol, new_symbol, effective_date, old_name
    from {{ ref('symbol_changes') }}
),

nse as (
    select old_symbol, new_symbol, effective_date
    from (
        select
            old_symbol,
            new_symbol,
            ex_date as effective_date,
            row_number() over (partition by old_symbol order by ex_date desc, _loaded_at desc) as rn
        from {{ source('raw', 'corporate_actions') }}
        where action_type = 'symbol_change'
    ) as ranked
    where rn = 1
)

select
    coalesce(n.old_symbol, s.old_symbol)         as old_symbol,
    coalesce(n.new_symbol, s.new_symbol)         as new_symbol,
    coalesce(n.effective_date, s.effective_date) as effective_date,
    s.old_name,
    case when n.old_symbol is not null then 'nse' else 'seed' end as source
from seed as s
full outer join nse as n on s.old_symbol = n.old_symbol
