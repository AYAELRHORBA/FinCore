-- The fact holds every eligible payment exactly once: no payment lost, none multiplied.
select coalesce(p.payment_id, f.payment_id) as payment_id, count(f.payment_id) as fact_rows
from (select payment_id from {{ ref('stg_payments') }} where is_eligible) as p
full outer join {{ ref('fact_transaction_reconciliation') }} as f on p.payment_id = f.payment_id
group by coalesce(p.payment_id, f.payment_id)
having count(f.payment_id) <> 1 or count(p.payment_id) <> 1
