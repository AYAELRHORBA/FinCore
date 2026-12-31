# Architecture decision log

| # | Decision | Rationale |
|---|---|---|
| 1 | Batch lakehouse focused on financial reconciliation | Business relevance; complements a separate streaming project |
| 2 | PostgreSQL + CSV + JSON Lines sources | Realistic heterogeneous integration |
| 3 | Databricks, Delta Lake, PySpark | ACID tables, `MERGE`, time travel, managed Spark |
| 4 | Medallion layers + audit schema | Separation of raw history, conformed data and business semantics |
| 5 | dbt Core for Gold | Versioned SQL models, lineage, tests and documentation |
| 6 | Python reference implementation of the rules | Fast CI test oracle independent of the cluster |
| 7 | `DECIMAL(18,2)` money, UTC time, single currency | Correct financial arithmetic, manageable scope |
| 8 | Manual or scripted upload to a landing volume | A serverless workspace cannot reach a local database; no public DB exposure |
| 9 | Full rebuild of small Gold tables | Simpler and correct; incremental Gold is an optimisation |
| 10 | Lakeflow Jobs for orchestration | Native dependencies, retries and run history |
| 11 | GitHub Actions: Ruff + pytest | Fast, credential-free CI on every push and pull request |
| 12 | Azure services, streaming and ML out of scope | Focus on reliable batch engineering |
| 13 | dbt builds in `gold_build`, `publish` copies to `gold` | The dashboard never reads data that has not passed the quality gate |
| 14 | Exception history is replaced one `as_of` at a time | Replaying a run gives the same events; `as_of` can only move forward |
| 15 | Both sides of an equal-version conflict are quarantined | Neither version can be trusted; the accepted Silver row stays |
| 16 | Pending payments are not exceptions | Their deadline has not passed; an exception opens when they become overdue |
| 17 | One storage interface, with a local implementation | The same stages run on Databricks and in CI, without a cluster or credentials |
| 18 | Bronze files are read by the driver | Batches hold a few thousand rows; much larger files would need `spark.read` |
