select
  settlement_id,
  payment_id,
  settlement_date as settled_at,
  gross_amount,
  fee_amount,
  net_amount,
  settlement_status = 'CONFIRMED' as is_qualified
from {{ source('silver', 'settlements') }}
