-- The exceptions marked OPEN are exactly the ones that are true at as_of.
select coalesce(e.exception_id, c.exception_id) as exception_id
from (
  select exception_id from {{ ref('reconciliation_exceptions') }} where state = 'OPEN'
) as e
full outer join {{ ref('int_open_exceptions') }} as c on e.exception_id = c.exception_id
where e.exception_id is null or c.exception_id is null
