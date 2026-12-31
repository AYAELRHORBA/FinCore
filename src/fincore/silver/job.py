"""Silver: one current, valid row per business key."""

from __future__ import annotations

import time

from pyspark.sql import functions as F

from fincore.audit.log import SUCCEEDED, AuditLog, StageMetrics
from fincore.contracts import CONTRACTS
from fincore.ingestion.landing import LandedBatch
from fincore.silver.transform import decide, silver_ddl, standardise
from fincore.storage import TableStore


def create_silver_tables(store: TableStore) -> None:
    for name, contract in CONTRACTS.items():
        store.create("silver", name, silver_ddl(contract))


def process_batch(store: TableStore, audit: AuditLog, batch: LandedBatch) -> StageMetrics:
    """Validate, deduplicate and merge one Bronze batch.

    The order of the writes makes a retry safe: quarantine and Silver are idempotent
    MERGEs, and the checkpoint is only written once both have succeeded.
    """
    started = time.monotonic()
    contract, manifest = batch.contract, batch.manifest
    name = contract.source_system
    bronze = store.read("bronze", name).where(
        f"batch_id = '{manifest.batch_id}' AND file_sha256 = '{manifest.file_sha256}'"
    )
    decided = decide(standardise(bronze, contract), store.read("silver", name), contract)
    # Counted before the MERGE: afterwards the same rows would look like duplicates.
    counts = {r["decision"]: r["count"] for r in decided.groupBy("decision").count().collect()}

    run_columns = [F.lit(audit.run_id).alias("run_id"), F.current_timestamp()]
    if counts.get("reject"):
        audit.quarantine(decided.where("decision = 'reject'").select(
            "source_system", "source_key", "batch_id", run_columns[0], "reason_codes",
            "raw_payload", run_columns[1].alias("quarantined_at"), "file_sha256",
            "row_position",
        ))
    if counts.get("insert") or counts.get("update"):
        accepted = decided.where("decision IN ('insert', 'update')").select(
            *contract.column_names, "record_hash", "source_system", "batch_id",
            "file_sha256", "row_position", run_columns[0],
            run_columns[1].alias("processed_at"),
        )
        store.merge("silver", name, accepted, [contract.business_key],
                    update_when="s.updated_at > t.updated_at")

    inserted, updated = counts.get("insert", 0), counts.get("update", 0)
    metrics = StageMetrics(
        "silver", *batch.key, received=sum(counts.values()), accepted=inserted + updated,
        rejected=counts.get("reject", 0), deduplicated=counts.get("duplicate", 0),
        inserted=inserted, updated=updated,
        elapsed_seconds=round(time.monotonic() - started, 3),
    )
    audit.record_metrics(metrics)
    audit.register_batch(manifest, "silver", SUCCEEDED)
    return metrics
