select company_id, count(*) as current_versions
from {{ ref('dim_company') }}
where is_current
group by company_id
having count(*) <> 1
