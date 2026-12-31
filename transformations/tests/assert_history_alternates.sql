-- Each transition starts from the state the previous one ended in.
with ordered as (
  select
    *,
    lag(to_state) over (partition by exception_id order by as_of) as expected_from_state
  from {{ ref('exception_status_history') }}
)

select * from ordered
where not (from_state <=> expected_from_state) or from_state <=> to_state
