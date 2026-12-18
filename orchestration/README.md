# orchestration

Lakeflow Jobs definition of the FinCore workflow:

`validate_manifests -> bronze -> silver -> gold (dbt) -> quality_gate -> publish`

Each task depends on the previous one, transient failures are retried a bounded number of times,
and the run is parameterised by `as_of` so that time-only runs can move pending records to overdue.
