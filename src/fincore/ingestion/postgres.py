"""Incremental extract of payments from PostgreSQL to the landing layout.

    python -m fincore.ingestion.postgres seed --source data/source/payments
    python -m fincore.ingestion.postgres extract --landing data/landing

``extract`` reads the rows after the cursor ``(updated_at, payment_id)`` and before the end
of the window, writes them as an immutable CSV batch with its manifest, and only then moves
the cursor. The pair makes the order total: rows sharing one timestamp are never skipped.

If the process stops between the batch and the cursor, the next run extracts the same rows
again in a new batch. Silver drops them as exact duplicates.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import shutil
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

from fincore.contracts import PAYMENTS
from fincore.ingestion.manifest import build_manifest

SCHEMA_FILE = Path(__file__).resolve().parents[3] / "sql" / "postgres_payments.sql"


@dataclass(frozen=True)
class Cursor:
    updated_at: str
    payment_id: str


START = Cursor("0001-01-01T00:00:00+00:00", "")


def connect():
    """Connect with the POSTGRES_* environment variables; see ``.env.example``."""
    import psycopg

    return psycopg.connect(
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=os.environ.get("POSTGRES_PORT", "5432"),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ.get("POSTGRES_PASSWORD"),
        options="-c timezone=UTC",
    )


def load_cursor(path: Path) -> Cursor:
    if not path.exists():
        return START
    return Cursor(**json.loads(path.read_text(encoding="utf-8")))


def save_cursor(path: Path, cursor: Cursor) -> None:
    """Replace the file in one step, so a crash never leaves a half-written cursor."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(asdict(cursor), indent=2), encoding="utf-8")
    os.replace(temporary, path)


def seed(connection, source: Path, through_batch: int | None = None) -> int:
    """Load generated payment files, keeping the newest version of each payment."""
    columns = PAYMENTS.column_names
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in columns if c != "payment_id")
    statement = (
        f"INSERT INTO payments ({', '.join(columns)}) "
        f"VALUES ({', '.join(['%s'] * len(columns))}) "
        f"ON CONFLICT (payment_id) DO UPDATE SET {updates} "
        f"WHERE payments.updated_at < EXCLUDED.updated_at"
    )
    folders = sorted(source.glob("batch_*"))
    if not folders:
        raise FileNotFoundError(f"no payment batch found in {source}")
    total = 0
    with connection.transaction(), connection.cursor() as cursor:
        cursor.execute(SCHEMA_FILE.read_text(encoding="utf-8"))
        for directory in folders:
            if through_batch and int(directory.name.split("_")[1]) > through_batch:
                continue
            with open(directory / "payments.csv", encoding="utf-8", newline="") as handle:
                rows = [[row[c] for c in columns] for row in csv.DictReader(handle)]
            cursor.executemany(statement, rows)
            total += len(rows)
    return total


def _next_batch_id(root: Path) -> str:
    numbers = [int(p.name.split("_")[1]) for p in root.glob("batch_*")]
    return f"batch_{max(numbers, default=0) + 1:04d}"


def _text(value: object) -> object:
    return value.isoformat() if isinstance(value, datetime) else value


def extract(connection, landing: Path, state_file: Path,
            window_end: datetime | None = None) -> Path | None:
    """Write one batch and return its folder, or None when nothing has changed.

    The default window ends one minute ago. This leaves time for transactions in progress
    to commit: a row that appeared behind the cursor would never be extracted.
    """
    window_end = window_end or datetime.now(timezone.utc) - timedelta(minutes=1)
    start = load_cursor(state_file)
    columns = PAYMENTS.column_names
    with connection.transaction(), connection.cursor() as cursor:
        cursor.execute(
            f"SELECT {', '.join(columns)} FROM payments "
            "WHERE (updated_at, payment_id) > (%s::timestamptz, %s) AND updated_at < %s "
            "ORDER BY updated_at, payment_id",
            (start.updated_at, start.payment_id, window_end),
        )
        rows = cursor.fetchall()
    if not rows:
        return None

    root = landing / "payments"
    root.mkdir(parents=True, exist_ok=True)
    batch_id = _next_batch_id(root)
    # Built under another name and renamed once complete: readers never see half a batch.
    building = root / f".{batch_id}.building"
    shutil.rmtree(building, ignore_errors=True)
    building.mkdir()
    data_file = building / "payments.csv"
    with open(data_file, "w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(columns)
        writer.writerows([_text(value) for value in row] for row in rows)
    manifest = build_manifest("payments", batch_id, data_file, start.updated_at,
                              window_end.isoformat(), PAYMENTS.schema_version)
    (building / "manifest.json").write_text(manifest.to_json(), encoding="utf-8")
    os.replace(building, root / batch_id)

    last = dict(zip(columns, rows[-1], strict=True))
    save_cursor(state_file, Cursor(last["updated_at"].isoformat(), last["payment_id"]))
    return root / batch_id


def main() -> None:
    parser = argparse.ArgumentParser(description="Payments source: seed and extract.")
    commands = parser.add_subparsers(dest="command", required=True)
    seeding = commands.add_parser("seed", help="load generated payments into PostgreSQL")
    seeding.add_argument("--source", type=Path, default=Path("data/source/payments"))
    seeding.add_argument("--through-batch", type=int)
    extracting = commands.add_parser("extract", help="write the changes as a landing batch")
    extracting.add_argument("--landing", type=Path, default=Path("data/landing"))
    extracting.add_argument("--state", type=Path, default=Path("data/state/payments.json"))
    extracting.add_argument("--window-end", type=datetime.fromisoformat,
                            help="upper bound with its offset, 2026-01-02T00:00:00+00:00")
    args = parser.parse_args()
    if args.command == "extract" and args.window_end and args.window_end.tzinfo is None:
        parser.error("--window-end needs a UTC offset, e.g. 2026-01-02T00:00:00+00:00")
    with connect() as connection:
        if args.command == "seed":
            print(f"Loaded {seed(connection, args.source, args.through_batch)} rows")
        else:
            batch = extract(connection, args.landing, args.state, args.window_end)
            print(f"Wrote {batch}" if batch else "No change since the last extract")


if __name__ == "__main__":
    main()
