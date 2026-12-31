# Runbook

## Start from PostgreSQL
Set the `POSTGRES_*` variables of `.env.example` in your shell, then:
```bash
python -m fincore.generation.generator --config config/project.yaml \
    --out data/landing --payments-out data/source
python -m fincore.ingestion.postgres seed --source data/source/payments
python -m fincore.ingestion.postgres extract --landing data/landing
```
Settlement and accounting files go straight to `data/landing`, as if an external system had delivered
them. Payments are loaded into PostgreSQL and come back as an incremental extract. A second `extract`
prints "No change since the last extract". The cursor is in `data/state/payments.json`.

Without PostgreSQL, leave out `--payments-out`: the generator then writes the payment batches itself.

## Upload the batches
```bash
databricks fs cp -r data/landing dbfs:/Volumes/fincore/raw/landing --overwrite
```

## Run the pipeline
```bash
databricks bundle run fincore_reconciliation --var="warehouse_id=<id>" \
    --params as_of=2026-01-10T00:00:00Z
```

| Parameter | Use |
|---|---|
| `as_of` | evaluation time in UTC; defaults to the start of the job. It cannot be earlier than the last run |
| `max_batch` | ignore later batches |
| `replay` | `true` processes batches that are already done |

## Replay the five days one by one
This shows the exceptions opening and resolving. Start from empty tables, because `as_of` only moves
forward.

| Run | `max_batch` | `as_of` |
|---|---|---|
| 1 | 1 | 2026-01-02T00:00:00Z |
| 2 | 2 | 2026-01-03T00:00:00Z |
| 3 | 3 | 2026-01-04T00:00:00Z |
| 4 | 4 | 2026-01-05T00:00:00Z |
| 5 | 5 | 2026-01-06T00:00:00Z |
| 6 (time only) | | 2026-01-10T00:00:00Z |

## Replay a batch
Run with `replay=true`. Bronze identity `(source_system, batch_id, file_sha256, row_position)` prevents
duplicate raw rows, and the Silver `MERGE` only applies newer versions: the business state is unchanged,
and `audit.stage_metrics` shows the rows as `deduplicated`.

## Trace a number back to its source file
```sql
SELECT f.payment_id, f.primary_status,
       p.batch_id AS payment_batch, s.batch_id AS settlement_batch, a.batch_id AS accounting_batch
FROM fincore.gold.fact_transaction_reconciliation f
JOIN fincore.silver.payments p ON p.payment_id = f.payment_id
LEFT JOIN fincore.silver.settlements s ON s.settlement_id = f.settlement_id
LEFT JOIN fincore.silver.accounting a ON a.entry_id = f.entry_id
WHERE f.payment_id = '<payment_id>';
```

## Investigate rejects
```sql
SELECT source_system, reason_codes, count(*)
FROM fincore.audit.quarantined_records
WHERE run_id = '<run_id>'
GROUP BY ALL;
```

## Recover a failed run
1. Read `error_message` in `audit.pipeline_runs`, and `audit.batch_registry` for the batch.
2. Fix the cause (schema, manifest mismatch, transient error).
3. Repair the job run, or start a new one with the same `as_of`. A batch is marked as done only after its
   data has been written, so finished work is skipped and interrupted work is done again safely.

## A batch is rejected
A wrong checksum, row count or column stops that batch only. The others are loaded, but nothing is
published, because the missing rows would look like missing settlements. Deliver the batch again with a
correct manifest and rerun.

## Failed quality gate
Gold keeps its last published version. Read the failed rules, fix, rerun:
```sql
SELECT rule_name, severity, observed_value, expected_value
FROM fincore.audit.data_quality_results
WHERE run_id = '<run_id>' AND NOT passed;
```
