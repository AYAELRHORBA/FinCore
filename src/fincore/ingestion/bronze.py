"""Bronze: append raw rows once, with the metadata needed to trace them."""

from __future__ import annotations

import time
from datetime import datetime, timezone

from fincore.audit.log import SUCCEEDED, AuditLog, StageMetrics
from fincore.contracts import CONTRACTS, SourceContract
from fincore.ingestion.landing import LandedBatch, read_records
from fincore.storage import TableStore

ROW_IDENTITY = ["source_system", "batch_id", "file_sha256", "row_position"]


def bronze_ddl(contract: SourceContract) -> str:
    raw_columns = ", ".join(f"{name} STRING" for name in contract.column_names)
    return (
        f"source_system STRING, batch_id STRING, file_sha256 STRING, row_position BIGINT, "
        f"{raw_columns}, raw_payload STRING, is_malformed BOOLEAN, "
        f"run_id STRING, ingested_at TIMESTAMP"
    )


def create_bronze_tables(store: TableStore) -> None:
    for name, contract in CONTRACTS.items():
        store.create("bronze", name, bronze_ddl(contract))


def ingest_batch(store: TableStore, audit: AuditLog, batch: LandedBatch) -> StageMetrics:
    """Load one validated batch. Rows already present are recognised and skipped."""
    started = time.monotonic()
    contract, manifest = batch.contract, batch.manifest
    now = datetime.now(timezone.utc)
    identity = (manifest.source_system, manifest.batch_id, manifest.file_sha256)
    rows = [
        (*identity, r["row_position"], *(r[c] for c in contract.column_names),
         r["raw_payload"], r["is_malformed"], audit.run_id, now)
        for r in read_records(batch)
    ]
    already_loaded = (
        store.read("bronze", contract.source_system)
        .where(f"batch_id = '{manifest.batch_id}' AND file_sha256 = '{manifest.file_sha256}'")
        .count()
    )
    if rows:
        frame = store.spark.createDataFrame(rows, bronze_ddl(contract))
        store.merge("bronze", contract.source_system, frame, ROW_IDENTITY)

    inserted = len(rows) - already_loaded
    metrics = StageMetrics(
        "bronze", *identity, received=len(rows), accepted=inserted, rejected=0,
        deduplicated=already_loaded, inserted=inserted, updated=0,
        elapsed_seconds=round(time.monotonic() - started, 3),
    )
    audit.record_metrics(metrics)
    # The checkpoint comes last: a crash before this line only means a harmless rerun.
    audit.register_batch(manifest, "bronze", SUCCEEDED)
    return metrics
