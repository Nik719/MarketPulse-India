-- Every split or bonus must have produced a positive adjustment factor.
select action_id, source_symbol, ex_date, action_type, adjustment_factor
from {{ ref('stg_corporate_actions') }}
where action_type in ('split', 'bonus')
  and (adjustment_factor is null or adjustment_factor <= 0)
