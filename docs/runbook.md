# Runbook

## Generate and land a batch
```bash
python -m fincore.generation.generator --config config/project.yaml --out data/landing
```
Upload `data/landing/<source>/batch_NNNN/` (data file + `manifest.json`) to
`/Volumes/fincore/raw/landing/<source>/batch_NNNN/`.

## Run the pipeline
Run the FinCore Lakeflow job with an explicit `as_of` parameter (UTC).

## Replay a batch
Rerun the job on the same batch. Bronze identity `(source_system, batch_id, file_sha256, row position)`
prevents duplicate raw rows; Silver `MERGE` only applies newer versions, so the business state is unchanged.

## Investigate rejects
```sql
SELECT source_system, reason_codes, count(*)
FROM fincore.audit.quarantined_records
WHERE run_id = '<run_id>'
GROUP BY ALL;
```

## Recover a failed run
1. Read `audit.pipeline_runs` and `audit.batch_registry` for the failed stage.
2. Fix the cause (schema, manifest mismatch, transient error).
3. Rerun the job: checkpoints advance only after successful writes, so completed stages are idempotent.

## Failed quality gate
Gold is not published. Inspect `audit.data_quality_results` for failed rules, fix, rerun.
