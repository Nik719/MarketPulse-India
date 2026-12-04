-- SCD Type 2 rule: for one company, version periods [valid_from, valid_to) never overlap.
select a.company_id, a.company_key as version_a, b.company_key as version_b
from {{ ref('dim_company') }} as a
inner join {{ ref('dim_company') }} as b
    on a.company_id = b.company_id
   and a.company_key <> b.company_key
   and a.valid_from < b.valid_to
   and b.valid_from < a.valid_to
