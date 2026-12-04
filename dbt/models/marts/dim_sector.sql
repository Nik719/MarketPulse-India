select
    {{ dbt.hash('sector_name') }} as sector_key,
    sector_name,
    nifty_index
from {{ ref('nifty_sectors') }}
