"""Writes run, batch, metric and quality records to the audit schema.

Every write is a MERGE on a natural key, so retrying a stage never duplicates a record.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import TYPE_CHECKING

from fincore.audit.schema import AUDIT_TABLES
from fincore.ingestion.manifest import BatchManifest
from fincore.storage import TableStore

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

RUNNING, SUCCEEDED, FAILED = "RUNNING", "SUCCEEDED", "FAILED"
BatchKey = tuple[str, str, str]  # source_system, batch_id, file_sha256


@dataclass(frozen=True)
class StageMetrics:
    stage: str
    source_system: str
    batch_id: str
    file_sha256: str
    received: int
    accepted: int
    rejected: int
    deduplicated: int
    inserted: int
    updated: int
    elapsed_seconds: float

    def __post_init__(self) -> None:
        if self.received != self.accepted + self.rejected + self.deduplicated:
            raise ValueError(f"unbalanced stage metrics: {self}")


@dataclass(frozen=True)
class CheckResult:
    rule_name: str
    severity: str  # "error" blocks publication, "warn" does not
    observed: str
    expected: str
    passed: bool


def _now() -> datetime:
    return datetime.now(timezone.utc)


class AuditLog:
    def __init__(self, store: TableStore, run_id: str, as_of: datetime):
        self.store = store
        self.run_id = run_id
        self.as_of = as_of

    def _write(self, table: str, rows: list[tuple], keys: list[str]) -> None:
        if rows:
            frame = self.store.spark.createDataFrame(rows, AUDIT_TABLES[table])
            self.store.merge("audit", table, frame, keys, update_when="1 = 1")

    # -- runs -----------------------------------------------------------------
    def start_run(self) -> None:
        self._write("pipeline_runs",
                    [(self.run_id, _now(), None, self.as_of, RUNNING, None)], ["run_id"])

    def finish_run(self, status: str, error: str | None = None) -> None:
        from pyspark.sql import functions as F

        runs = self.store.read("audit", "pipeline_runs").where(F.col("run_id") == self.run_id)
        row = runs.first()
        started_at = row["started_at"].astimezone(timezone.utc) if row else None
        self._write(
            "pipeline_runs",
            [(self.run_id, started_at, _now(), self.as_of, status, error and error[:2000])],
            ["run_id"],
        )

    # -- batches --------------------------------------------------------------
    def register_batch(self, manifest: BatchManifest, stage: str, status: str,
                       error: str | None = None) -> None:
        self._write(
            "batch_registry",
            [(manifest.source_system, manifest.batch_id, manifest.file_sha256,
              manifest.expected_row_count, stage, status, self.run_id, _now(), error)],
            ["source_system", "batch_id", "file_sha256", "stage"],
        )

    def completed_batches(self, stage: str) -> set[BatchKey]:
        """Batches whose ``stage`` succeeded: this is the pipeline checkpoint."""
        rows = (
            self.store.read("audit", "batch_registry")
            .where(f"stage = '{stage}' AND stage_status = '{SUCCEEDED}'")
            .select("source_system", "batch_id", "file_sha256").collect()
        )
        return {tuple(row) for row in rows}

    # -- metrics and quality --------------------------------------------------
    def record_metrics(self, m: StageMetrics) -> None:
        self._write(
            "stage_metrics",
            [(self.run_id, m.stage, m.source_system, m.batch_id, m.received, m.accepted,
              m.rejected, m.deduplicated, m.inserted, m.updated, m.elapsed_seconds,
              m.file_sha256)],
            ["run_id", "stage", "source_system", "batch_id", "file_sha256"],
        )

    def record_checks(self, results: list[CheckResult]) -> None:
        self._write(
            "data_quality_results",
            [(self.run_id, r.rule_name, r.severity, r.observed, r.expected, r.passed, _now())
             for r in results],
            ["run_id", "rule_name"],
        )

    def quarantine(self, records: DataFrame) -> None:
        """Store rejected rows once, identified by their position in the source file."""
        self.store.merge("audit", "quarantined_records", records,
                         ["source_system", "batch_id", "file_sha256", "row_position"])
