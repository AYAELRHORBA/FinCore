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
