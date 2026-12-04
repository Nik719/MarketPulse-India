-- Nifty 50 members since January 2023 (current and former), from the reference seed.
select
    upper(trim(symbol))      as symbol,
    trim(company_name)       as company_name,
    trim(sector)             as sector,
    trim(industry)           as industry,
    nifty_member_from,
    nifty_member_to,
    nifty_member_to is null  as is_current_nifty50
from {{ ref('nifty50_companies') }}
