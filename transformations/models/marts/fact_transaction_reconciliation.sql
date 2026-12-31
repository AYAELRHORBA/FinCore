-- SQL version of fincore.reconciliation.rules.reconcile_payment. An integration test
-- compares both, payment by payment.
{%- set tolerance = money("'" ~ var('amount_tolerance') ~ "'") %}

with matches as (
  select
    *,
    settlement_id is not null as has_settlement,
    entry_id is not null as has_entry,
    {{ as_of() }} >= timestampadd(day, {{ var('settlement_deadline_days') }}, paid_at)
      as settlement_overdue,
    {{ as_of() }} >= timestampadd(day, {{ var('accounting_deadline_days') }}, settled_at)
      as accounting_overdue
  from {{ ref('int_payment_matches') }}
),

flagged as (
  select
    *,
    -- Listed in order of precedence: the first flag is the primary status.
    filter(
      array(
        case when is_ambiguous then 'AMBIGUOUS_MATCH' end,
        case when not is_ambiguous and not has_settlement and not settlement_overdue
          then 'PENDING_SETTLEMENT' end,
        case when not is_ambiguous and not has_settlement and settlement_overdue
          then 'MISSING_SETTLEMENT' end,
        case when has_settlement and (
            abs(gross_amount - amount) > {{ tolerance }}
            or abs(gross_amount - fee_amount - net_amount) > {{ tolerance }})
          then 'AMOUNT_MISMATCH' end,
        case when has_settlement and not has_entry and not accounting_overdue
          then 'PENDING_ACCOUNTING' end,
        case when has_settlement and not has_entry and accounting_overdue
          then 'MISSING_ACCOUNTING' end,
        case when has_settlement and has_entry and (
            abs(booked_amount - (amount - fee_amount)) > {{ tolerance }}
            or abs(booked_amount - net_amount) > {{ tolerance }})
          then 'ACCOUNTING_MISMATCH' end
      ),
      flag -> flag is not null
    ) as reason_flags
  from matches
)

select
  payment_id,
  merchant_id,
  payment_date,
  {{ money('amount') }} as payment_amount,
  {{ money('gross_amount') }} as settlement_gross,
  {{ money('fee_amount') }} as settlement_fee,
  {{ money('net_amount') }} as settlement_net,
  {{ money('booked_amount') }} as booked_amount,
  case when size(reason_flags) = 0 then 'RECONCILED' else reason_flags[0] end as primary_status,
  reason_flags,
  settlement_id,
  entry_id
from flagged
