select
  payment_id,
  merchant_id,
  payment_date as paid_at,
  cast(payment_date as date) as payment_date,
  amount,
  payment_status,
  payment_status = 'SUCCESS' as is_eligible
from {{ source('silver', 'payments') }}
