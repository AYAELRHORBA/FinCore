select
  merchant_id,
  min(payment_date) as first_payment_date,
  max(payment_date) as last_payment_date
from {{ ref('stg_payments') }}
group by merchant_id
