# FinCore — Financial Data Lakehouse & Reconciliation Platform

[![CI](https://github.com/AYAELRHORBA/FinCore/actions/workflows/ci.yml/badge.svg)](https://github.com/AYAELRHORBA/FinCore/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-Lakehouse-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-ACID-00ADD4)
![dbt](https://img.shields.io/badge/dbt-Core-FF694B?logo=dbt&logoColor=white)
![License](https://img.shields.io/badge/license-MIT-green)

FinCore integrates **payment, settlement and accounting data** from three independent systems into a
Databricks lakehouse, and answers the question every financial operations team asks each morning:

> *Was every successful payment settled with the right amount and booked correctly in accounting —
> and if not, which ones, why, and since when?*

It ingests heterogeneous batches incrementally, enforces data contracts, quarantines invalid records,
handles duplicates and late-arriving data, reconciles the three sources at transaction level and
publishes trustworthy Gold datasets and KPIs for reporting.

---

## Contents
- [Business problem](#business-problem)
- [Architecture](#architecture)
- [Medallion layers](#medallion-layers)
- [Reconciliation engine](#reconciliation-engine)
- [Reliability: idempotency, late data and recovery](#reliability-idempotency-late-data-and-recovery)
- [Gold data model](#gold-data-model)
- [Orchestration and observability](#orchestration-and-observability)
- [Tech stack](#tech-stack)
- [Repository structure](#repository-structure)
- [Getting started](#getting-started)
- [Testing strategy](#testing-strategy)
- [Results](#results)
- [Scope](#scope)

---

## Business problem

A payment company receives data from three systems that do not agree by design:

| System | What it says | Typical problems |
|---|---|---|
| **Payments** (PostgreSQL) | A customer paid *X* MAD | duplicates, status changes, late updates |
| **Settlements** (CSV from the acquirer) | We transferred *X − fee* to the merchant | late files, wrong net amount, several settlements for one payment |
| **Accounting** (JSON Lines) | We booked *Y* in the ledger | missing entries, wrong booked amount |

FinCore turns these streams into **one reconciled view per payment**, an **exception queue** with a
full lifecycle (open → resolved → reopened), and **daily financial KPIs** — with every number traceable
back to the source batch it came from.

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        PG[(PostgreSQL<br/>payments)]
        CSV[/Settlement<br/>CSV batches/]
        JSON[/Accounting<br/>JSON Lines/]
    end

    PG -->|incremental extract<br/>cursor updated_at, payment_id| LAND
    CSV --> LAND
    JSON --> LAND

    subgraph Databricks["Databricks · Unity Catalog"]
        LAND[[Landing volume<br/>files + manifests]]
        BR[(Bronze<br/>raw Delta history)]
        SV[(Silver<br/>typed · deduplicated · MERGE)]
        QR[(Quarantine<br/>reason codes)]
        GD[(Gold · dbt<br/>facts · exceptions · KPIs)]
        AU[(Audit<br/>runs · metrics · quality)]

        LAND -->|checksum + row count| BR
        BR -->|PySpark validation| SV
        BR -->|invalid rows| QR
        SV -->|dbt models + tests| GD
        BR -.-> AU
        SV -.-> AU
        GD -.-> AU
    end

    GD --> DASH[Financial operations<br/>dashboard]
    JOB{{Lakeflow Jobs}} -. orchestrates .-> Databricks
    GHA{{GitHub Actions<br/>Ruff + pytest + pipeline tests}} -. validates code .-> JOB
```

Detailed design: [`docs/architecture.md`](docs/architecture.md).

## Medallion layers

| Layer | Purpose | Key techniques |
|---|---|---|
| **Landing** | Immutable source files with a `manifest.json` (SHA-256, row count, extraction window) | Unity Catalog volumes |
| **Bronze** | Append-only raw history with ingestion metadata and raw payload | Deterministic row identity → replay-safe |
| **Silver** | One current, typed, validated row per business key | Explicit schemas, `DECIMAL(18,2)`, window-function deduplication, Delta `MERGE` |
| **Quarantine** | Structurally invalid records, never silently dropped | Reason codes (`MISSING_REQUIRED`, `UNSUPPORTED_CURRENCY`, `INVALID_FEE`, …) |
| **Gold** | Business semantics: reconciliation fact, exceptions, dimensions, daily KPIs | dbt models, generic and singular tests, lineage |
| **Audit** | Run registry, batch registry, stage metrics, quality results | `received = accepted + rejected + deduplicated` per stage |

```mermaid
flowchart TD
    A[Batch lands] --> B{Manifest valid?<br/>checksum · row count}
    B -- no --> X[Fail batch<br/>audit.batch_registry]
    B -- yes --> C[Bronze append<br/>skip already-seen row identity]
    C --> D{Row passes<br/>data contract?}
    D -- no --> Q[Quarantine<br/>with reason codes]
    D -- yes --> E[Deduplicate by key + updated_at<br/>flag equal-version conflicts]
    E --> F[MERGE into Silver<br/>insert new · update only newer]
    F --> G[dbt Gold build + tests]
    G --> H{Quality gate}
    H -- fail --> Y[Do not publish<br/>audit.data_quality_results]
    H -- pass --> P[Publish Gold]
```

## Reconciliation engine

Each **successful** payment is matched one-to-one with its confirmed settlement and posted accounting
entry, then checked:

- `payment.amount = settlement.gross_amount`
- `gross_amount − fee_amount = net_amount`
- `booked_amount = expected net = settlement net`
- deadlines (configurable): settlement due **2 days** after payment, accounting due **2 days** after settlement, evaluated against an explicit `as_of` timestamp

```mermaid
flowchart TD
    S([Eligible SUCCESS payment]) --> A{More than one<br/>candidate record?}
    A -- yes --> AM[AMBIGUOUS_MATCH]
    A -- no --> B{Confirmed<br/>settlement?}
    B -- no --> B1{as_of ≥ due?}
    B1 -- no --> PS[PENDING_SETTLEMENT]
    B1 -- yes --> MS[MISSING_SETTLEMENT]
    B -- yes --> C{gross = amount and<br/>gross − fee = net?}
    C -- no --> MM[AMOUNT_MISMATCH]
    C -- yes --> D{Posted<br/>accounting?}
    D -- no --> D1{as_of ≥ due?}
    D1 -- no --> PA[PENDING_ACCOUNTING]
    D1 -- yes --> MA[MISSING_ACCOUNTING]
    D -- yes --> E{booked = net?}
    E -- no --> AC[ACCOUNTING_MISMATCH]
    E -- yes --> R[RECONCILED]
```

All applicable reason flags are kept next to the primary status, so a payment with both an amount and an
accounting discrepancy is never under-reported. Settlements or accounting entries whose payment does not
exist are detected separately as **orphans** (anti-join against *all* payments, so records of failed
payments are not mislabelled); those are reported as `INELIGIBLE_PAYMENT`.

Exceptions have a lifecycle — `first_seen_at`, `last_seen_at`, `resolved_at`, `OPEN`/`RESOLVED` — and a
status history: a late settlement resolves the exception, a new discrepancy reopens it.

Rules, precedence and acceptance scenarios: [`docs/reconciliation_rules.md`](docs/reconciliation_rules.md).

## Reliability: idempotency, late data and recovery

| Situation | Behaviour |
|---|---|
| Same batch replayed | Bronze row identity `(source, batch_id, file_sha256, row_position)` → no duplicate rows; same business state |
| Exact duplicate record | Dropped during Silver deduplication |
| Older version arrives after a newer one | Silver row unchanged (`MERGE` updates only newer `updated_at`) |
| Two versions with the same timestamp but different content | Flagged as a conflict (`VERSION_CONFLICT` in quarantine), never chosen arbitrarily |
| Late settlement or accounting | Reconciliation re-evaluated; exception resolved |
| No new files, time passes | Run with a later `as_of` moves pending records to overdue |
| Failure after a write but before checkpoint | Rerun is idempotent; checkpoints advance only after successful writes |
| Invalid newer record | Quarantined; it never overwrites the accepted version |

## Gold data model

```mermaid
erDiagram
    dim_date ||--o{ fact_transaction_reconciliation : "payment_date"
    dim_merchant ||--o{ fact_transaction_reconciliation : "merchant_id"
    fact_transaction_reconciliation ||--o{ reconciliation_exceptions : "payment_id"
    reconciliation_exceptions ||--o{ exception_status_history : "exception_id"
    dim_date ||--o{ agg_daily_reconciliation : "date"

    fact_transaction_reconciliation {
        string payment_id PK
        string merchant_id FK
        date payment_date FK
        decimal payment_amount
        decimal settlement_gross
        decimal settlement_fee
        decimal settlement_net
        decimal booked_amount
        string primary_status
        array reason_flags
        string settlement_id
        string entry_id
    }
    reconciliation_exceptions {
        string exception_id PK
        string payment_id
        string reason
        string state
        timestamp first_seen_at
        timestamp last_seen_at
        timestamp resolved_at
    }
    exception_status_history {
        string exception_id FK
        string from_state
        string to_state
        timestamp as_of
    }
    agg_daily_reconciliation {
        date payment_date PK
        int eligible_payments
        int reconciled_payments
        decimal gross_volume
        decimal settled_net_volume
        decimal booked_volume
        decimal discrepancy_amount
    }
```

`gold.reconciliation_runs` also keeps one row per evaluated `as_of`. dbt builds these tables in the
`gold_build` schema; they are copied to `gold` only after the quality gate has passed.

**Dashboard KPIs** (built on Gold only): eligible payments, reconciliation rate (reconciled / eligible),
pending payments, open overdue exceptions, orphan records, gross / settled / booked volumes, monetary
discrepancies and daily trends.

## Orchestration and observability

```mermaid
flowchart LR
    V[validate_manifests] --> B[bronze_ingest] --> S[silver_merge] --> G[gold_dbt_build] --> Q[quality_gate] --> P[publish]
```

The Lakeflow job is parameterised by `as_of`, retries transient failures a bounded number of times and
records every run in the `audit` schema:

| Table | Content |
|---|---|
| `pipeline_runs` | run id, start/end, `as_of`, status, error |
| `batch_registry` | source, batch, file hash, stage status |
| `stage_metrics` | received / accepted / rejected / deduplicated / inserted / updated per stage |
| `data_quality_results` | rule, severity, observed vs expected, pass/fail |
| `quarantined_records` | source key, raw payload, reason codes |

## Tech stack

| Area | Tools |
|---|---|
| Languages | Python, SQL, Spark SQL |
| Processing | PySpark on Databricks |
| Storage | Delta Lake, Unity Catalog (catalog, schemas, volumes) |
| Transformation | dbt Core (`dbt-databricks`) |
| Sources | PostgreSQL, CSV, JSON Lines |
| Orchestration | Lakeflow Jobs, deployed with a Databricks bundle |
| Quality & testing | Data contracts, quarantine, dbt tests, pytest |
| CI | GitHub Actions, Ruff |

## Repository structure

```
FinCore/
├── .github/workflows/ci.yml        # Ruff, unit and integration tests on every push / PR
├── databricks.yml                  # bundle: deploys the job and the dashboard
├── config/project.example.yaml     # catalog, generation and reconciliation settings
├── docs/                           # architecture, contracts, rules, decisions, runbook
├── notebooks/                      # Databricks entry points (thin; logic lives in src/)
│   ├── 00_environment_check.py
│   ├── 01_bootstrap.py             # catalog, schemas, volume, tables
│   ├── 02_ … 06_                   # one notebook per job task
│   └── 90_record_failure.py        # marks a failed run in the audit schema
├── sql/                            # PostgreSQL schema of the payment system
├── src/fincore/
│   ├── contracts.py                # source data contracts (single source of truth)
│   ├── config.py                   # typed YAML configuration
│   ├── generation/                 # deterministic synthetic sources + edge cases
│   ├── ingestion/                  # PostgreSQL extract, batch manifests, Bronze ingestion
│   ├── silver/                     # validation, deduplication, MERGE
│   ├── quality/                    # structural rules, reason codes, quality gate
│   ├── reconciliation/             # reference implementation of the rules
│   ├── audit/                      # run and metric logging
│   ├── storage.py                  # Unity Catalog tables and MERGE
│   ├── pipeline.py                 # the stages, in job order
│   └── local.py                    # same pipeline on one machine, without Databricks
├── transformations/                # dbt project (Gold)
├── orchestration/                  # Lakeflow Jobs definition
├── dashboard/                      # dashboard definition
└── tests/                          # unit and integration tests
```

## Getting started

### 1. Local setup
```bash
git clone https://github.com/AYAELRHORBA/FinCore.git
cd FinCore
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt && pip install -e .
cp config/project.example.yaml config/project.yaml
pytest
```

### 2. Generate synthetic sources
```bash
python -m fincore.generation.generator --config config/project.yaml --out data/landing
```
This writes 5 batches per source (10,000 payments by default, fixed seed) with injected edge cases —
missing and late settlements, amount and accounting mismatches, ambiguous matches, duplicates, newer
versions, invalid records and orphans. Expected cases are written to `expected_cases.csv`, never into the
source files.

### 3. Run the whole pipeline locally (optional)
```bash
pip install -e ".[local]"        # Spark, Delta and dbt; needs Java 17 or 21
python -m fincore.local --as-of 2026-01-10T00:00:00Z
```

### 4. Run on Databricks
1. Install the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) and run
   `databricks auth login`.
2. Deploy the code, the job and the dashboard:
   `databricks bundle deploy --var="warehouse_id=<sql-warehouse-id>"`.
3. In the deployed folder, run `notebooks/01_bootstrap.py` to create the catalog, schemas, landing
   volume and tables.
4. Upload the batches: `databricks fs cp -r data/landing dbfs:/Volumes/fincore/raw/landing --overwrite`.
5. Run the job with an `as_of` parameter:
   `databricks bundle run fincore_reconciliation --params as_of=2026-01-10T00:00:00Z`
   (add the same `--var` as in step 2).

To start from PostgreSQL, or to replay the five days one by one, follow the
[runbook](docs/runbook.md).

Operations guide: [`docs/runbook.md`](docs/runbook.md).

## Testing strategy

| Level | What is tested | Where |
|---|---|---|
| Unit | Data contracts, quality rules, manifests, generator determinism, every reconciliation scenario | `tests/unit/` — runs in CI |
| Data | Uniqueness, not-null, accepted values, relationships, fact grain, totals | dbt tests |
| Integration | Replay, late arrivals, older versions, conflicts, crash recovery, time-only runs, blocked publication, PostgreSQL extract | `tests/integration/` — real Spark, Delta tables, dbt and PostgreSQL in CI |

The pure-Python reconciliation module is the **test oracle** for the SQL Gold model: both must classify
the deterministic acceptance scenarios identically. An integration test compares them payment by payment
on 2,500 generated payments, and does the same for the Python and PySpark quality rules.

## Results

The pipeline ran on Databricks (serverless) for five daily batches, then once more with no new data. All
six job runs succeeded, and the final statuses are identical to those of the local run:

| Status | Payments |
|---|---:|
| `RECONCILED` | 8,102 (89.8%) |
| `MISSING_SETTLEMENT` | 274 |
| `ACCOUNTING_MISMATCH` | 196 |
| `MISSING_ACCOUNTING` | 188 |
| `AMOUNT_MISMATCH` | 175 |
| `AMBIGUOUS_MATCH` | 90 |
| **Eligible payments** | **9,025** |

The pipeline has also run on Databricks (Free Edition): six runs that replay five daily deliveries, then one
run with no new data. It classified 9,025 eligible payments, with 89.8% reconciled, and gave the same number
of payments per status as the local run on the same data.

## Scope

All data is **synthetic** and generated with a fixed seed. v1 deliberately keeps the business scope
focused: single currency (MAD), one-to-one matching, transaction-level accounting summaries and
fictional, configurable deadlines. Refunds, chargebacks, partial settlements, FX and many-to-one matching
are natural extensions. Design decisions are recorded in [`docs/decisions.md`](docs/decisions.md).

---

**Author:** Aya El Rhorba — [LinkedIn](https://www.linkedin.com/in/aya-el-rhorba-70218a33a) · [GitHub](https://github.com/AYAELRHORBA)
