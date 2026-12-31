-- Current state of every exception ever seen, derived from its history.
with lifecycle as (
  select
    exception_id,
    min(as_of) as first_seen_at,
    max_by(struct(source_system, source_key, payment_id, reason, to_state, as_of), as_of)
      as latest
  from {{ ref('exception_status_history') }}
  group by exception_id
),

-- The run before each run: the last time a resolved exception was still seen.
runs as (
  select
    as_of,
    lag(as_of) over (order by as_of) as previous_as_of,
    max(as_of) over () as last_as_of
  from {{ ref('reconciliation_runs') }}
)

select
  l.exception_id,
  l.latest.payment_id as payment_id,
  l.latest.source_system as source_system,
  l.latest.source_key as source_key,
  l.latest.reason as reason,
  l.latest.to_state as state,
  l.first_seen_at,
  case when l.latest.to_state = 'OPEN' then r.last_as_of else r.previous_as_of end
    as last_seen_at,
  case when l.latest.to_state = 'RESOLVED' then l.latest.as_of end as resolved_at
from lifecycle as l
inner join runs as r on l.latest.as_of = r.as_of
