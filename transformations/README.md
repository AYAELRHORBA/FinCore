# transformations (dbt)

Gold layer built with dbt Core (`dbt-databricks`). Silver Delta tables are declared as dbt sources;
every Gold model is built from them with `ref()`, and tested with generic tests (unique, not_null,
accepted_values, relationships) and singular tests (fact grain, reconciliation totals).

| Model | Grain |
|---|---|
| `dim_date` | one UTC calendar date |
| `dim_merchant` | one merchant |
| `fact_transaction_reconciliation` | one eligible payment |
| `reconciliation_exceptions` | one current exception |
| `exception_status_history` | one lifecycle transition |
| `agg_daily_reconciliation` | one payment date |

The status rules must match the reference implementation in `src/fincore/reconciliation/rules.py`.
