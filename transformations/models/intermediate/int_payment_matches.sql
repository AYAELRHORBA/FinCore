-- One row per eligible payment with its candidate records. Candidates are grouped before
-- the join, so several settlements for one payment can never multiply the payment.
with settlements as (
  select
    payment_id,
    count(distinct settlement_id) as candidates,
    min(settlement_id) as settlement_id,
    min(settled_at) as settled_at,
    min(gross_amount) as gross_amount,
    min(fee_amount) as fee_amount,
    min(net_amount) as net_amount
  from {{ ref('stg_settlements') }}
  where is_qualified
  group by payment_id
),

entries as (
  select
    payment_id,
    count(distinct entry_id) as candidates,
    min(entry_id) as entry_id,
    min(booked_amount) as booked_amount
  from {{ ref('stg_accounting') }}
  where is_qualified
  group by payment_id
),

joined as (
  select
    p.payment_id,
    p.merchant_id,
    p.paid_at,
    p.payment_date,
    p.amount,
    coalesce(s.candidates, 0) > 1 or coalesce(e.candidates, 0) > 1 as is_ambiguous,
    s.settlement_id,
    s.settled_at,
    s.gross_amount,
    s.fee_amount,
    s.net_amount,
    e.entry_id,
    e.booked_amount
  from {{ ref('stg_payments') }} as p
  left join settlements as s on p.payment_id = s.payment_id
  left join entries as e on p.payment_id = e.payment_id
  where p.is_eligible
)

-- For an ambiguous payment no candidate is chosen, so no amount is reported.
select
  payment_id,
  merchant_id,
  paid_at,
  payment_date,
  amount,
  is_ambiguous,
  {% for column in ['settlement_id', 'settled_at', 'gross_amount', 'fee_amount',
                    'net_amount', 'entry_id', 'booked_amount'] -%}
  case when not is_ambiguous then {{ column }} end as {{ column }}{{ "," if not loop.last }}
  {% endfor %}
from joined
