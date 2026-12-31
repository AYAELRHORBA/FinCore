"""The pipeline stages, in the order in which the Lakeflow job runs them.

``validate_manifests -> bronze_ingest -> silver_merge -> gold_dbt_build -> quality_gate
-> publish``. The Gold build is a dbt task, so it is not in this module.

Each stage can be rerun on its own. It reads its work list from the audit tables and only
marks a batch as done after the data has been written.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

from fincore.audit.log import FAILED, SUCCEEDED, AuditLog, CheckResult, StageMetrics
from fincore.audit.schema import AUDIT_TABLES
from fincore.ingestion.bronze import create_bronze_tables, ingest_batch
from fincore.ingestion.landing import LandedBatch, check_batch, discover_batches
from fincore.quality.gate import run_quality_gate
from fincore.silver.job import create_silver_tables, process_batch
from fincore.storage import TableStore

# ``reconciliation_runs`` comes last: once it shows an as_of, the other tables have it too.
GOLD_TABLES = (
    "dim_date",
    "dim_merchant",
    "fact_transaction_reconciliation",
    "agg_daily_reconciliation",
    "exception_status_history",
    "reconciliation_exceptions",
    "reconciliation_runs",
)


def parse_as_of(text: str) -> datetime:
    """Parse the ``as_of`` job parameter; a value without an offset is read as UTC."""
    value = datetime.fromisoformat(text.strip().replace("Z", "+00:00"))
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def create_tables(store: TableStore) -> None:
    for name, ddl in AUDIT_TABLES.items():
        store.create("audit", name, ddl)
    create_bronze_tables(store)
    create_silver_tables(store)


class Pipeline:
    def __init__(self, store: TableStore, landing: str | Path, run_id: str, as_of: datetime,
                 max_batch: int | None = None, replay: bool = False):
        self.store = store
        self.landing = landing
        self.max_batch = max_batch
        self.replay = replay
        self.audit = AuditLog(store, run_id, as_of)

    @contextmanager
    def _recorded(self) -> Iterator[None]:
        """Mark the run as failed when a stage raises, then let the error through."""
        try:
            yield
        except Exception as error:
            self.audit.finish_run(FAILED, f"{type(error).__name__}: {error}")
            raise

    def _batches(self) -> list[LandedBatch]:
        return discover_batches(self.landing, self.max_batch)

    def _pending(self, previous: str, stage: str) -> list[LandedBatch]:
        ready = self.audit.completed_batches(previous)
        done = set() if self.replay else self.audit.completed_batches(stage)
        return [b for b in self._batches() if b.key in ready and b.key not in done]

    def _refuse_past_as_of(self) -> None:
        """History is written forward in time: an earlier as_of would contradict it."""
        if not self.store.exists("gold_build", "reconciliation_runs"):
            return
        latest = self.store.read("gold_build", "reconciliation_runs").agg(
            F.max(F.unix_timestamp("as_of"))).first()[0]
        if latest is not None and self.audit.as_of.timestamp() < latest:
            last = datetime.fromtimestamp(latest, timezone.utc).isoformat()
            raise ValueError(f"as_of is earlier than the last evaluated run ({last})")

    def validate_manifests(self) -> dict[str, list[str]]:
        """Check every landed batch. Bad batches are recorded, not loaded, and make the
        quality gate block publication until they are delivered again."""
        create_tables(self.store)
        self.audit.start_run()
        with self._recorded():
            self._refuse_past_as_of()
            batches = self._batches()
            if not batches:
                raise FileNotFoundError(f"no batch found in {self.landing}")
            already_valid = self.audit.completed_batches("validate")
            failures = {}
            for batch in batches:
                errors = check_batch(batch)
                if errors:
                    failures[f"{batch.contract.source_system}/{batch.directory.name}"] = errors
                    self.audit.register_batch(batch.manifest, "validate", FAILED,
                                              "; ".join(errors))
                elif batch.key not in already_valid:
                    self.audit.register_batch(batch.manifest, "validate", SUCCEEDED)
            return failures

    def bronze_ingest(self) -> list[StageMetrics]:
        with self._recorded():
            return [ingest_batch(self.store, self.audit, batch)
                    for batch in self._pending("validate", "bronze")]

    def silver_merge(self) -> list[StageMetrics]:
        with self._recorded():
            return [process_batch(self.store, self.audit, batch)
                    for batch in self._pending("bronze", "silver")]

    def quality_gate(self) -> list[CheckResult]:
        with self._recorded():
            return run_quality_gate(self.store, self.audit)

    def publish(self) -> None:
        """Copy the checked build to the ``gold`` schema, which the dashboard reads."""
        with self._recorded():
            for table in GOLD_TABLES:
                self.store.replace("gold", table, self.store.read("gold_build", table))
            self.audit.finish_run(SUCCEEDED)
