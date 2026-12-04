-- Current descriptive attributes per company: the input of the dim_company snapshot.
select
    symbol          as company_id,
    symbol,
    company_name    as name,
    sector,
    industry
from {{ ref('stg_nifty50_companies') }}
