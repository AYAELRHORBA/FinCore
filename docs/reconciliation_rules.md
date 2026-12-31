# Reconciliation rules

Reference implementation: `src/fincore/reconciliation/rules.py` (tested in `tests/unit/`).

1. Only `SUCCESS` payments are eligible; matching is one-to-one on `payment_id`.
2. Only `CONFIRMED` settlements and `POSTED` accounting entries qualify.
3. Settlement checks: `payment.amount = gross_amount` and `gross_amount - fee_amount = net_amount`.
4. Accounting checks: `booked_amount = amount - fee_amount = net_amount`.
5. Exact decimal equality at two decimals (tolerance configurable, default `0.00`).
6. Deadlines (fictional, configurable): settlement due 2 days after payment; accounting due 2 days after
   confirmed settlement. Overdue when `as_of >= due_at`. Time-only runs move pending records to overdue.
7. Orphans are detected with anti-joins against **all** payments, so records of failed or pending payments
   are reported as ineligible-source issues (`INELIGIBLE_PAYMENT`), not orphans.

## Status precedence
`AMBIGUOUS_MATCH -> PENDING/MISSING_SETTLEMENT -> AMOUNT_MISMATCH -> PENDING/MISSING_ACCOUNTING
-> ACCOUNTING_MISMATCH -> RECONCILED`. All applicable flags are kept alongside the primary status.

## Exception lifecycle
Stable exception identity (`payment_id` or source record + reason), `first_seen_at`, `last_seen_at`,
`resolved_at`, state `OPEN`/`RESOLVED`. Exceptions resolve when late data arrives and reopen if the
discrepancy recurs. Runs are keyed by `as_of`, so replays never duplicate history events.

`PENDING_*` is a status, not an exception: the exception opens when the deadline passes.
For an ambiguous payment no candidate is chosen, so its settlement and booked amounts stay empty and are
not part of the daily volumes.

## Discrepancy amount
For each payment, the largest gap found between the amounts that should be equal. The gaps are not added
together, because one wrong net amount usually breaks both the settlement and the accounting check.

## Acceptance scenarios
| Scenario | Expected |
|---|---|
| Payment 1000, fee 20, gross 1000 / net 980, booked 980 | RECONCILED |
| No settlement, before / after deadline | PENDING_SETTLEMENT / MISSING_SETTLEMENT |
| Late settlement and accounting | RECONCILED, previous exception resolved |
| Payment 750, fee 15, net 725 | AMOUNT_MISMATCH |
| Net 1960, booked 1900 | ACCOUNTING_MISMATCH |
| No accounting, before / after deadline | PENDING_ACCOUNTING / MISSING_ACCOUNTING |
| Settlement with unknown payment | ORPHAN_RECORD |
| Two settlements for one payment | AMBIGUOUS_MATCH, no fact fan-out |
| Same batch replayed | identical state, no duplicates |
| Older version after newer | Silver unchanged |
| Invalid ID / amount / currency | quarantined with reason |
