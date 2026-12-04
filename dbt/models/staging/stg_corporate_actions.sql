-- Typed corporate actions, one row per action, with the price-adjustment factor for
-- splits and bonus issues. Prices BEFORE the ex-date are multiplied by the factor.
--   split from face value F_old to F_new : factor = F_new / F_old
--   bonus a new shares for b held        : factor = b / (a + b)
-- Dividends, demergers and rights have no automatic factor (see seed corporate_action_overrides).
with source as (
    select * from {{ source('raw', 'corporate_actions') }}
    where action_type <> 'symbol_change'
),

deduped as (
    select
        *,
        row_number() over (partition by action_id order by _loaded_at desc) as rn
    from source
),

symbol_changes as (
    select old_symbol, new_symbol from {{ ref('stg_symbol_changes') }}
)

select
    d.action_id,
    d.symbol                                   as source_symbol,
    coalesce(sc.new_symbol, d.symbol)          as company_id,
    d.company_name,
    d.purpose,
    d.action_type,
    d.face_value,
    d.ex_date,
    d.record_date,
    d.dividend_amount,
    d.split_old_face_value,
    d.split_new_face_value,
    d.bonus_new_shares,
    d.bonus_held_shares,
    case
        when d.action_type = 'split'
             and d.split_old_face_value > 0 and d.split_new_face_value > 0
            then d.split_new_face_value / d.split_old_face_value
        when d.action_type = 'bonus'
             and d.bonus_new_shares > 0 and d.bonus_held_shares > 0
            then d.bonus_held_shares / (d.bonus_new_shares + d.bonus_held_shares)
    end                                        as adjustment_factor,
    d._loaded_at                               as loaded_at
from deduped as d
left join symbol_changes as sc on d.symbol = sc.old_symbol
where d.rn = 1
