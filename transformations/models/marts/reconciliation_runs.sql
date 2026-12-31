{{ config(**one_slice_per_run()) }}

-- One row per evaluated as_of. It dates the last run in which an exception was seen.
select
  current_timestamp() as built_at,
  {{ as_of() }} as as_of
