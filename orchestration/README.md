# orchestration

`fincore_job.yml` defines the Lakeflow job, `fincore_dashboard.yml` the dashboard. Both are deployed by
`databricks.yml`, at the root of the repository.

`validate_manifests -> bronze_ingest -> silver_merge -> gold_dbt_build -> quality_gate -> publish`

- Each task depends on the previous one and is retried at most twice. The quality gate is not retried.
- `as_of` sets the evaluation time, so a time-only run can move pending records to overdue.
- `record_failure` runs only when a task fails, and writes the failure to `audit.pipeline_runs`.
