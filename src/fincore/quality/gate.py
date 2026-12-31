"""Quality gate: decides whether the Gold build may be published.

Checks with severity ``error`` block publication; ``warn`` only reports. A payment without
a settlement is *not* a quality failure: it is a business exception, visible in Gold.
"""

from __future__ import annotations

from decimal import Decimal
from typing import TYPE_CHECKING

from pyspark.sql import functions as F

from fincore.audit.log import FAILED, AuditLog, CheckResult
from fincore.contracts import CONTRACTS
from fincore.quality.rules import VERSION_CONFLICT
from fincore.storage import TableStore

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

MAX_QUARANTINE_RATE = Decimal("0.05")


class QualityGateError(RuntimeError):
    """Raised when a blocking check fails; Gold keeps its last published version."""


def _check(name: str, observed: object, expected: object, severity: str = "error",
           passed: bool | None = None) -> CheckResult:
    ok = observed == expected if passed is None else passed
    return CheckResult(name, severity, str(observed), str(expected), bool(ok))


def _count_and_sum(frame: DataFrame, count, amount: str) -> tuple:
    row = frame.agg(count.alias("n"), F.sum(amount).alias("total")).first()
    return row["n"] or 0, row["total"] or Decimal("0.00")


def _batch_checks(store: TableStore, audit: AuditLog) -> list[CheckResult]:
    registry = store.read("audit", "batch_registry")
    failed = registry.where(
        (F.col("run_id") == audit.run_id) & (F.col("stage_status") == FAILED)
    ).count()
    results = [_check("landed_batches_valid", failed, 0)]

    loaded = registry.where("stage = 'bronze' AND stage_status = 'SUCCEEDED'")
    for name in CONTRACTS:
        expected = (loaded.where(F.col("source_system") == name)
                    .agg(F.sum("expected_row_count")).first()[0] or 0)
        rows = store.read("bronze", name).count()
        results.append(_check(f"bronze_{name}_rows_match_manifests", rows, expected))
        # Without payments every other record would look like an orphan. The two other
        # sources may legitimately arrive later.
        severity = "error" if name == "payments" else "warn"
        results.append(_check(f"bronze_{name}_not_empty", rows, "> 0", severity, rows > 0))
    return results


def _silver_checks(store: TableStore) -> list[CheckResult]:
    results = []
    for name, contract in CONTRACTS.items():
        silver = store.read("silver", name)
        key = contract.business_key
        rows, keys = silver.agg(F.count("*"), F.countDistinct(key)).first()
        results.append(_check(f"silver_{name}_key_unique", keys, rows))
        any_null = F.greatest(*[F.col(c).isNull().cast("int")
                                for c in contract.required_columns])
        nulls = silver.where(any_null == 1).count()
        results.append(_check(f"silver_{name}_required_not_null", nulls, 0))
    return results


def _gold_checks(store: TableStore, audit: AuditLog) -> list[CheckResult]:
    evaluated = store.read("gold_build", "reconciliation_runs").agg(
        F.max(F.unix_timestamp("as_of"))).first()[0]
    eligible = store.read("silver", "payments").where("payment_status = 'SUCCESS'")
    fact = store.read("gold_build", "fact_transaction_reconciliation")
    daily = store.read("gold_build", "agg_daily_reconciliation")

    silver_count, silver_total = _count_and_sum(eligible, F.count("*"), "amount")
    fact_count, fact_total = _count_and_sum(fact, F.count("*"), "payment_amount")
    daily_count, daily_total = _count_and_sum(daily, F.sum("eligible_payments"), "gross_volume")
    unique_payments = fact.select("payment_id").distinct().count()
    return [
        _check("gold_built_for_this_as_of", evaluated, int(audit.as_of.timestamp())),
        _check("gold_fact_grain", unique_payments, fact_count),
        _check("gold_fact_covers_eligible_payments", fact_count, silver_count),
        _check("gold_fact_total_amount", fact_total, silver_total),
        _check("gold_daily_eligible_payments", daily_count, fact_count),
        _check("gold_daily_gross_volume", daily_total, fact_total),
    ]


def _warnings(store: TableStore, audit: AuditLog) -> list[CheckResult]:
    totals = (
        store.read("audit", "stage_metrics")
        .where((F.col("run_id") == audit.run_id) & (F.col("stage") == "silver"))
        .agg(F.sum("received"), F.sum("rejected")).first()
    )
    received, rejected = totals[0] or 0, totals[1] or 0
    rate = Decimal(rejected) / Decimal(received) if received else Decimal(0)
    conflicts = store.read("audit", "quarantined_records").where(
        (F.col("run_id") == audit.run_id)
        & F.array_contains("reason_codes", VERSION_CONFLICT)
    ).count()
    return [
        _check("quarantine_rate", f"{rate:.4f}", f"<= {MAX_QUARANTINE_RATE}", "warn",
               rate <= MAX_QUARANTINE_RATE),
        _check("version_conflicts", conflicts, 0, "warn"),
    ]


def run_quality_gate(store: TableStore, audit: AuditLog) -> list[CheckResult]:
    """Record every check, then raise if a blocking one failed."""
    results = (_batch_checks(store, audit) + _silver_checks(store)
               + _gold_checks(store, audit) + _warnings(store, audit))
    audit.record_checks(results)
    blocking = [r for r in results if r.severity == "error" and not r.passed]
    if blocking:
        details = "; ".join(f"{r.rule_name}: got {r.observed}, expected {r.expected}"
                            for r in blocking)
        raise QualityGateError(f"publication blocked - {details}")
    return results
