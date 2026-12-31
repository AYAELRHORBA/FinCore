# Architecture

## Source-to-platform boundary
PostgreSQL (payments) runs locally. A Python job extracts changes with a composite cursor
`(updated_at, payment_id)` and a bounded window into immutable CSV batches. Settlement (CSV) and
accounting (JSON Lines) batches are produced alongside. Every file gets a `manifest.json`
(checksum, row count, extraction window). Files are uploaded to a Unity Catalog volume; everything
after landing is automated in Databricks. No database is exposed publicly.

## Layers
| Layer | Storage | Responsibility |
|---|---|---|
| Landing | UC volume `raw.landing` | Immutable source files and manifests |
| Bronze | Delta, append-only | Raw records + ingestion metadata (`run_id`, `batch_id`, file hash, row position, raw payload); replay-safe identity |
| Silver | Delta, `MERGE` | Typed, validated, deduplicated; one current row per business key; invalid rows to quarantine |
| Gold | Delta via dbt | Reconciliation fact, exceptions and history, dimensions, daily KPIs. Built in `gold_build`, published to `gold` |
| Audit | Delta | Runs, batch registry, stage metrics, quality results, quarantine |

## Idempotency and recovery
- Bronze row identity: `(source_system, batch_id, file_sha256, row_position)`; a replayed file inserts nothing.
- Silver keeps the latest valid version per key; older arrivals are ignored; equal-version conflicts are flagged.
- Before every `MERGE`, the source is reduced to one row per target key, so joins never multiply rows.
- Checkpoints and batch status advance only after the target write succeeds.
- Independent Delta tables are not one atomic transaction: Gold publication is gated by the quality step.

## Quality gates
| Check | Behaviour |
|---|---|
| Schema / required columns | fail the batch and block publication |
| Manifest checksum or row count | fail the batch and block publication |
| Null keys, bad types, currency, status, amount domain | quarantine the row with reason codes |
| Duplicate keys | drop exact duplicates, flag conflicts |
| Bronze rows different from the manifests, or no payments at all | block publication |
| Silver uniqueness / not-null | block publication |
| Gold fact grain and totals | block publication |
| Missing cross-source record | reconciliation exception, not a quality failure |
