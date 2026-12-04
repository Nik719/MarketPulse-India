-- Every event that rescales historical prices: splits and bonus issues from NSE, plus
-- manual rows from the corporate_action_overrides seed (for example a demerger factor).
-- An override for the same company and ex-date replaces the NSE-derived factor.
with overrides as (
    select
        coalesce(sc.new_symbol, upper(trim(o.symbol)))   as company_id,
        cast(o.ex_date as date)                          as ex_date,
        o.action_type                                    as action_type,
        cast(o.adjustment_factor as {{ dbt.type_float() }}) as adjustment_factor
    from {{ ref('corporate_action_overrides') }} as o
    left join {{ ref('stg_symbol_changes') }} as sc on upper(trim(o.symbol)) = sc.old_symbol
    where o.symbol is not null and o.adjustment_factor is not null
),

nse as (
    select a.company_id, a.ex_date, a.action_type, a.adjustment_factor
    from {{ ref('stg_corporate_actions') }} as a
    where a.adjustment_factor is not null
      and not exists (
          select 1 from overrides as o
          where o.company_id = a.company_id and o.ex_date = a.ex_date
      )
)

select company_id, ex_date, action_type, adjustment_factor, 'nse' as source from nse
union all
select company_id, ex_date, action_type, adjustment_factor, 'override' as source from overrides
