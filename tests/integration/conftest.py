"""Integration tests run the real pipeline: Spark, Delta tables and the dbt project."""

from __future__ import annotations

import csv
import importlib.util
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from fincore.config import load_config
from fincore.contracts import CONTRACTS
from fincore.ingestion.manifest import build_manifest

# These tests need `pip install -e ".[local]"` and Java. Without them, only the unit tests run.
if importlib.util.find_spec("pyspark") is None or importlib.util.find_spec("deltalake") is None:
    collect_ignore = ["test_pipeline.py", "test_oracle.py"]

ROOT = Path(__file__).resolve().parents[2]
T0 = datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc)


def day(number: float) -> datetime:
    """A moment ``number`` days after the first payment."""
    return T0 + timedelta(days=number)


def payment(pid="P1", amount="1000.00", status="SUCCESS", at=T0, version=None, **other):
    return {"payment_id": pid, "merchant_id": "M1", "payment_date": at.isoformat(),
            "amount": amount, "currency": "MAD", "payment_status": status,
            "updated_at": (version or at).isoformat(), **other}


def settlement(sid="S1", pid="P1", gross="1000.00", fee="20.00", net="980.00",
               at=T0, version=None, status="CONFIRMED", **other):
    return {"settlement_id": sid, "payment_id": pid, "settlement_date": at.isoformat(),
            "gross_amount": gross, "fee_amount": fee, "net_amount": net, "currency": "MAD",
            "settlement_status": status, "updated_at": (version or at).isoformat(), **other}


def entry(eid="A1", pid="P1", booked="980.00", at=T0, status="POSTED", **other):
    return {"entry_id": eid, "payment_id": pid, "posting_date": at.isoformat(),
            "booked_amount": booked, "currency": "MAD", "entry_status": status,
            "updated_at": at.isoformat(), **other}


class Workspace:
    """A landing folder and a lakehouse, isolated for one test."""

    def __init__(self, spark, root: Path):
        from fincore.local import LocalDeltaStore

        config = load_config(ROOT / "config" / "project.example.yaml")
        self.spark = spark
        self.landing = root / "landing"
        self.store = LocalDeltaStore(spark, config, root / "lake")
        self.runs = 0

    def land(self, number: int, **sources: list[dict]) -> None:
        for name, rows in sources.items():
            contract = CONTRACTS[name]
            folder = self.landing / name / f"batch_{number:04d}"
            folder.mkdir(parents=True)
            path = folder / f"{name}.{contract.file_format}"
            with open(path, "w", encoding="utf-8", newline="") as handle:
                if contract.file_format == "csv":
                    writer = csv.DictWriter(handle, contract.column_names)
                    writer.writeheader()
                    writer.writerows(rows)
                else:
                    handle.writelines(json.dumps(row) + "\n" for row in rows)
            manifest = build_manifest(name, folder.name, path, "", "")
            (folder / "manifest.json").write_text(manifest.to_json(), encoding="utf-8")

    def run(self, as_of: datetime, **options):
        from fincore.local import run_pipeline

        self.runs += 1
        return run_pipeline(self.store, self.landing, as_of, f"run-{self.runs}", **options)

    def rows(self, layer: str, table: str, where: str = "1 = 1") -> list[dict]:
        return [r.asDict() for r in self.store.read(layer, table).where(where).collect()]

    def statuses(self) -> dict[str, str]:
        return {r["payment_id"]: r["primary_status"]
                for r in self.rows("gold", "fact_transaction_reconciliation")}

    def exceptions(self) -> dict[tuple[str, str], str]:
        return {(r["source_key"], r["reason"]): r["state"]
                for r in self.rows("gold", "reconciliation_exceptions")}

    def transitions(self) -> list[tuple]:
        rows = self.rows("gold", "exception_status_history")
        return [(r["reason"], r["from_state"], r["to_state"])
                for r in sorted(rows, key=lambda r: (r["as_of"], r["reason"]))]


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    from fincore.local import local_spark

    session = local_spark(tmp_path_factory.mktemp("spark"))
    yield session
    session.stop()


@pytest.fixture
def workspace(spark, tmp_path):
    for database in ("silver", "gold_build"):
        spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")
    return Workspace(spark, tmp_path)
