# Data contracts (v1)

All data is synthetic. Timestamps are UTC. Money is `Decimal` in Python and `DECIMAL(18,2)` in Spark/SQL;
binary floats are never used for financial amounts. The executable version of these contracts is
`src/fincore/contracts.py`.

| Source | Format | Business key | Grain |
|---|---|---|---|
| Payments | PostgreSQL extract -> CSV | `payment_id` | one current payment per ID |
| Settlements | CSV | `settlement_id` | one current settlement per ID; at most one accepted settlement per payment |
| Accounting | JSON Lines | `entry_id` | one current summary per ID; at most one accepted summary per payment |

## Payments
| Field | Type | Rule |
|---|---|---|
| payment_id | STRING | required, stable |
| merchant_id | STRING | required |
| payment_date | TIMESTAMP | required |
| amount | DECIMAL(18,2) | required, > 0 |
| currency | STRING | `MAD` |
| payment_status | STRING | `SUCCESS`, `FAILED`, `PENDING` |
| updated_at | TIMESTAMP | source version |

## Settlements
| Field | Type | Rule |
|---|---|---|
| settlement_id | STRING | required, stable |
| payment_id | STRING | required |
| settlement_date | TIMESTAMP | required |
| gross_amount | DECIMAL(18,2) | required, > 0 |
| fee_amount | DECIMAL(18,2) | 0 <= fee <= gross |
| net_amount | DECIMAL(18,2) | reported net |
| currency | STRING | `MAD` |
| settlement_status | STRING | `CONFIRMED`, `PENDING`, `FAILED` |
| updated_at | TIMESTAMP | source version |

## Accounting
| Field | Type | Rule |
|---|---|---|
| entry_id | STRING | required, stable |
| payment_id | STRING | required |
| posting_date | TIMESTAMP | required |
| booked_amount | DECIMAL(18,2) | required, > 0 |
| currency | STRING | `MAD` |
| entry_status | STRING | `POSTED`, `PENDING`, `REVERSED` |
| updated_at | TIMESTAMP | source version |

Accounting is a simplified transaction-level summary, not a double-entry ledger.

## Batch manifest
`source_system, batch_id, schema_version, file_path, file_sha256, expected_row_count,
extraction_start, extraction_end, created_at` — see `src/fincore/ingestion/manifest.py`.

Landing layout: `/Volumes/<catalog>/raw/landing/<source>/batch_NNNN/<file>` + `manifest.json`.
