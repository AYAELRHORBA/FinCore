"""Silver transformations: typing, structural rules and version selection.

These functions only build DataFrames. The rules mirror
``fincore.quality.rules.validate_record``, and a test compares both row by row.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from fincore.contracts import SUPPORTED_CURRENCIES, SourceContract
from fincore.quality import rules

LINEAGE = ["source_system", "batch_id", "file_sha256", "row_position"]


def silver_ddl(contract: SourceContract) -> str:
    return (
        f"{contract.spark_ddl()}, record_hash STRING, source_system STRING, batch_id STRING, "
        f"file_sha256 STRING, row_position BIGINT, run_id STRING, processed_at TIMESTAMP"
    )


def _typed(name: str, logical_type: str) -> Column:
    """Convert raw text to its contract type; anything that does not fit becomes NULL."""
    raw = F.col(name)
    if logical_type == "STRING":
        return raw
    is_money = logical_type.startswith("DECIMAL")
    pattern = rules.DECIMAL_PATTERN if is_money else rules.TIMESTAMP_PATTERN
    converted = F.expr(f"try_cast(trim({name}) AS {logical_type})")
    return F.when(F.trim(raw).rlike(pattern), converted)


def _reasons(contract: SourceContract) -> Column:
    checks: list[tuple[Column, str]] = [(F.col("is_malformed"), rules.MALFORMED_RECORD)]
    well_formed = ~F.col("is_malformed")

    for field in contract.fields:
        raw = F.col(field.name)
        blank = raw.isNull() | (F.trim(raw) == "")
        if field.required:
            checks.append((well_formed & blank, f"{rules.MISSING_REQUIRED}:{field.name}"))
        if field.logical_type != "STRING":
            code = (rules.INVALID_DECIMAL if field.logical_type.startswith("DECIMAL")
                    else rules.INVALID_TIMESTAMP)
            unreadable = _typed(field.name, field.logical_type).isNull()
            checks.append((~blank & unreadable, f"{code}:{field.name}"))

    for name, allowed, code in (
        ("currency", SUPPORTED_CURRENCIES, rules.UNSUPPORTED_CURRENCY),
        (contract.status_field, contract.allowed_statuses, rules.ILLEGAL_STATUS),
    ):
        raw = F.col(name)
        checks.append((raw.isNotNull() & (raw != "") & ~raw.isin(sorted(allowed)), code))

    money = "DECIMAL(18,2)"
    amount = _typed(rules.AMOUNT_FIELDS[contract.source_system], money)
    checks.append((amount <= 0, rules.NON_POSITIVE_AMOUNT))
    if contract.source_system == "settlements":
        fee = _typed("fee_amount", money)
        checks.append(((fee < 0) | (fee > amount), rules.INVALID_FEE))

    codes = F.array(*[F.when(condition, F.lit(code)) for condition, code in checks])
    return F.array_sort(F.filter(codes, lambda code: code.isNotNull()))


def standardise(bronze: DataFrame, contract: SourceContract) -> DataFrame:
    """Add typed columns, reason codes and a content hash to raw Bronze rows."""
    typed = [_typed(f.name, f.logical_type).alias(f.name) for f in contract.fields]
    return bronze.select(
        *typed,
        *LINEAGE,
        "raw_payload",
        F.col(contract.business_key).alias("source_key"),
        _reasons(contract).alias("reason_codes"),
    ).withColumn(
        "record_hash", F.sha2(F.to_json(F.struct(*contract.column_names)), 256)
    )


def decide(records: DataFrame, current: DataFrame, contract: SourceContract) -> DataFrame:
    """Give every row one decision: reject, insert, update or duplicate.

    * Two rows with the same key and ``updated_at`` but different content are both
      rejected as a conflict: neither can be trusted over the other.
    * Among the remaining valid rows, the latest version of each key is the candidate.
    * A candidate is applied only if it is newer than the current Silver row.
    """
    key = contract.business_key
    valid = F.size("reason_codes") == 0
    same_version = Window.partitionBy("_valid", key, "updated_at")
    newest_first = (
        Window.partitionBy("_usable", key)
        .orderBy(F.col("updated_at").desc(), "batch_id", "file_sha256", "row_position")
    )
    target = current.select(
        F.col(key).alias("_key"),
        F.col("updated_at").alias("_current_version"),
        F.col("record_hash").alias("_current_hash"),
    )
    ranked = (
        records.withColumn("_valid", valid)
        .withColumn("_conflict", F.col("_valid") & (
            F.min("record_hash").over(same_version) != F.max("record_hash").over(same_version)))
        .withColumn("_usable", F.col("_valid") & ~F.col("_conflict"))
        .withColumn("_rank", F.row_number().over(newest_first))
        .join(target, F.col(key) == F.col("_key"), "left")
    )
    conflicts_with_current = (
        F.col("_usable")
        & (F.col("updated_at") == F.col("_current_version"))
        & (F.col("record_hash") != F.col("_current_hash"))
    )
    is_conflict = F.col("_conflict") | F.coalesce(conflicts_with_current, F.lit(False))
    return (
        ranked.withColumn("_is_conflict", is_conflict)
        .withColumn(
            "reason_codes",
            F.when(F.col("_is_conflict"), F.array(F.lit(rules.VERSION_CONFLICT)))
            .otherwise(F.col("reason_codes")),
        )
        .withColumn(
            "decision",
            F.when(~F.col("_valid") | F.col("_is_conflict"), "reject")
            .when(F.col("_rank") > 1, "duplicate")
            .when(F.col("_key").isNull(), "insert")
            .when(F.col("updated_at") > F.col("_current_version"), "update")
            .otherwise("duplicate"),
        )
        .drop("_valid", "_conflict", "_usable", "_rank", "_is_conflict",
              "_key", "_current_version", "_current_hash")
    )
