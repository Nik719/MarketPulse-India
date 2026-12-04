-- One row per company per fiscal quarter: the latest filing, consolidated when one
-- exists, otherwise standalone. Amounts are in INR.
with latest as (
    select * from {{ ref('stg_financial_results') }}
    where version_rank = 1
),

preferred as (
    select
        *,
        row_number() over (
            partition by symbol, period_end
            order by case when is_consolidated then 0 else 1 end
        ) as basis_rank
    from latest
),

dates as (
    select date, fiscal_year, fiscal_quarter, fiscal_quarter_number from {{ ref('dim_date') }}
),

companies as (
    select company_key, company_id, symbol, valid_from, valid_to from {{ ref('dim_company') }}
)

select
    c.company_key,
    p.symbol,
    d.fiscal_year,
    d.fiscal_quarter,
    d.fiscal_quarter_number,
    p.period_start,
    p.period_end,
    case when p.is_consolidated then 'consolidated' else 'standalone' end as basis,
    p.template,
    p.revenue,
    p.revenue / 1e7                                                    as revenue_crore,
    p.net_profit,
    p.net_profit_attributable,
    p.net_profit / 1e7                                                 as net_profit_crore,
    p.eps_basic                                                        as eps,
    p.eps_diluted,
    p.total_debt,
    p.shares_outstanding,
    case when p.shares_outstanding > 0
         then p.net_profit_attributable / p.shares_outstanding end    as implied_eps,
    case when p.shares_outstanding > 0 and p.eps_basic <> 0
         then abs(p.eps_basic - p.net_profit_attributable / p.shares_outstanding) / abs(p.eps_basic)
    end                                                                as eps_check_diff_pct,
    -- When the market could first know these numbers: SEBI allows 45 days after a
    -- quarter (60 for the March year-end quarter). Used to avoid look-ahead in mart_valuation.
    cast({{ dbt.dateadd('day', '(case when d.fiscal_quarter_number = 4 then 60 else 45 end)', 'p.period_end') }} as date)
                                                                       as available_from,
    p.source,
    p.versions                                                         as filing_versions,
    p.file_sha256
from preferred as p
inner join dates as d on p.period_end = d.date
inner join companies as c
    on p.symbol = c.company_id
   and p.period_end >= c.valid_from
   and p.period_end < c.valid_to
where p.basis_rank = 1
