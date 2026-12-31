with payments as (
  select
    *,
    -- The largest gap found on the payment. Gaps are not added together, because one wrong
    -- net amount usually breaks both the settlement check and the accounting check.
    greatest(
      coalesce(abs(settlement_gross - payment_amount), 0),
      coalesce(abs(settlement_gross - settlement_fee - settlement_net), 0),
      coalesce(abs(booked_amount - (payment_amount - settlement_fee)), 0),
      coalesce(abs(booked_amount - settlement_net), 0)
    ) as discrepancy
  from {{ ref('fact_transaction_reconciliation') }}
)

select
  payment_date,
  count(*) as eligible_payments,
  count_if(primary_status = 'RECONCILED') as reconciled_payments,
  {{ money('sum(payment_amount)') }} as gross_volume,
  {{ money('coalesce(sum(settlement_net), 0)') }} as settled_net_volume,
  {{ money('coalesce(sum(booked_amount), 0)') }} as booked_volume,
  {{ money('sum(discrepancy)') }} as discrepancy_amount
from payments
group by payment_date
