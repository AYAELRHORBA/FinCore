"""Incremental extract against a real PostgreSQL database.

Skipped unless the POSTGRES_* variables point to a *test* database: it drops the table.
"""

from __future__ import annotations

import csv
import os
from datetime import datetime, timezone

import pytest

import fincore.ingestion.postgres as postgres
from fincore.contracts import PAYMENTS
from fincore.ingestion.landing import check_batch, discover_batches

pytestmark = pytest.mark.skipif(
    not os.environ.get("POSTGRES_DB", "").endswith("_test"),
    reason="needs POSTGRES_* variables for a database whose name ends with _test",
)


@pytest.fixture
def connection():
    with postgres.connect() as conn:
        conn.execute("DROP TABLE IF EXISTS payments")
        conn.execute(postgres.SCHEMA_FILE.read_text(encoding="utf-8"))
        conn.commit()
        yield conn


def upsert(connection, tmp_path, *rows):
    folder = tmp_path / "source" / "batch_0001"
    folder.mkdir(parents=True, exist_ok=True)
    with open(folder / "payments.csv", "w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(PAYMENTS.column_names)
        for pid, amount, updated_at in rows:
            writer.writerow([pid, "M1", "2026-01-01T08:00:00Z", amount, "MAD", "SUCCESS",
                             updated_at])
    postgres.seed(connection, folder.parent)


def extracted(folder) -> list[tuple[str, str]]:
    with open(folder / "payments.csv", encoding="utf-8", newline="") as handle:
        return [(r["payment_id"], r["amount"]) for r in csv.DictReader(handle)]


def at(hour: int) -> datetime:
    return datetime(2026, 1, 1, hour, tzinfo=timezone.utc)


def test_extract_is_incremental_bounded_and_ordered(connection, tmp_path):
    landing, state = tmp_path / "landing", tmp_path / "state.json"
    same_time = "2026-01-01T09:00:00.123456Z"
    upsert(connection, tmp_path, ("P2", "20.00", same_time), ("P1", "10.00", same_time),
           ("P3", "30.00", "2026-01-01T12:00:00Z"))

    first = postgres.extract(connection, landing, state, at(12))
    assert extracted(first) == [("P1", "10.00"), ("P2", "20.00")]
    assert postgres.extract(connection, landing, state, at(12)) is None

    upsert(connection, tmp_path, ("P1", "11.00", "2026-01-01T13:00:00Z"),
           ("P21", "21.00", same_time))
    second = postgres.extract(connection, landing, state, at(14))
    # P21 shares its timestamp with the cursor and comes after it: it is not lost.
    assert extracted(second) == [("P21", "21.00"), ("P3", "30.00"), ("P1", "11.00")]
    assert second.name == "batch_0002"
    assert [check_batch(b) for b in discover_batches(landing)] == [[], []]


def test_cursor_only_moves_after_the_batch_is_written(connection, tmp_path, monkeypatch):
    landing, state = tmp_path / "landing", tmp_path / "state.json"
    upsert(connection, tmp_path, ("P1", "10.00", "2026-01-01T09:00:00Z"))

    def crash(*args, **kwargs):
        raise OSError("disk full")

    with monkeypatch.context() as patch:
        patch.setattr(postgres, "build_manifest", crash)
        with pytest.raises(OSError):
            postgres.extract(connection, landing, state, at(12))
    assert not state.exists()
    assert discover_batches(landing) == []
    assert extracted(postgres.extract(connection, landing, state, at(12))) == [("P1", "10.00")]
