-- Eligible count and volume are identical in Silver, in the fact and in the daily KPIs.
with totals as (
  select
    (select count(*) from {{ ref('stg_payments') }} where is_eligible) as silver_count,
    (select coalesce(sum(amount), 0) from {{ ref('stg_payments') }} where is_eligible)
      as silver_volume,
    (select count(*) from {{ ref('fact_transaction_reconciliation') }}) as fact_count,
    (select coalesce(sum(payment_amount), 0) from {{ ref('fact_transaction_reconciliation') }})
      as fact_volume,
    (select coalesce(sum(eligible_payments), 0) from {{ ref('agg_daily_reconciliation') }})
      as daily_count,
    (select coalesce(sum(gross_volume), 0) from {{ ref('agg_daily_reconciliation') }})
      as daily_volume
)

select *
from totals
where
  silver_count <> fact_count or fact_count <> daily_count
  or silver_volume <> fact_volume or fact_volume <> daily_volume
