select
  entry_id,
  payment_id,
  booked_amount,
  entry_status = 'POSTED' as is_qualified
from {{ source('silver', 'accounting') }}
