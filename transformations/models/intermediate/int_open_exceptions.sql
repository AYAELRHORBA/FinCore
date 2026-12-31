-- Every exception that is true at as_of, one row per record and reason.
-- Pending payments are not exceptions: their deadline has not passed yet.
with payment_exceptions as (
  select
    'payments' as source_system,
    payment_id as source_key,
    payment_id,
    reason
  from {{ ref('fact_transaction_reconciliation') }}
  lateral view explode(reason_flags) flags as reason
  where reason not like 'PENDING%'
),

linked_records as (
  select 'settlements' as source_system, settlement_id as source_key, payment_id, is_qualified
  from {{ ref('stg_settlements') }}
  union all
  select 'accounting', entry_id, payment_id, is_qualified
  from {{ ref('stg_accounting') }}
),

-- Compared with all payments, so the record of a failed payment is not called an orphan.
source_exceptions as (
  select
    r.source_system,
    r.source_key,
    r.payment_id,
    case when p.payment_id is null then 'ORPHAN_RECORD' else 'INELIGIBLE_PAYMENT' end as reason
  from linked_records as r
  left join {{ ref('stg_payments') }} as p on r.payment_id = p.payment_id
  where p.payment_id is null or (r.is_qualified and not p.is_eligible)
)

select
  sha2(concat_ws('|', source_system, source_key, reason), 256) as exception_id,
  *
from (
  select * from payment_exceptions
  union all
  select * from source_exceptions
) as all_exceptions
