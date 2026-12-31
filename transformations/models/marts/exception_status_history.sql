{{ config(**one_slice_per_run()) }}

-- Append-only log of lifecycle transitions. The run compares the exceptions that are true
-- now with the state left by the *previous* as_of, so replaying a run gives the same events.
with open_now as (
  select * from {{ ref('int_open_exceptions') }}
),

previous_state as (
  {% if is_incremental() -%}
  select
    exception_id,
    max_by(struct(source_system, source_key, payment_id, reason, to_state), as_of) as latest
  from {{ this }}
  where as_of < {{ as_of() }}
  group by exception_id
  {%- else -%}
  select
    exception_id,
    struct(source_system, source_key, payment_id, reason, 'OPEN' as to_state) as latest
  from open_now
  where 1 = 0
  {%- endif %}
)

select
  coalesce(o.exception_id, p.exception_id) as exception_id,
  coalesce(o.source_system, p.latest.source_system) as source_system,
  coalesce(o.source_key, p.latest.source_key) as source_key,
  coalesce(o.payment_id, p.latest.payment_id) as payment_id,
  coalesce(o.reason, p.latest.reason) as reason,
  p.latest.to_state as from_state,
  case when o.exception_id is not null then 'OPEN' else 'RESOLVED' end as to_state,
  {{ as_of() }} as as_of
from open_now as o
full outer join previous_state as p on o.exception_id = p.exception_id
where
  coalesce(p.latest.to_state, 'NONE')
  <> case when o.exception_id is not null then 'OPEN' else 'RESOLVED' end
