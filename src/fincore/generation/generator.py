"""Deterministic synthetic data generator for the three FinCore source systems.

Produces, for each batch:

* ``payments/batch_NNNN/payments.csv``          (PostgreSQL-style extract)
* ``settlements/batch_NNNN/settlements.csv``    (acquirer settlement file)
* ``accounting/batch_NNNN/accounting.jsonl``    (accounting summaries)

plus a ``manifest.json`` next to every file and one ``expected_cases.csv`` at
the root. Injected edge cases are recorded *only* in ``expected_cases.csv``:
source files never carry test labels, exactly like real upstream systems.

Usage::

    python -m fincore.generation.generator --config config/project.yaml --out data/landing
"""

from __future__ import annotations

import argparse
import csv
import json
import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

from fincore.config import load_config
from fincore.contracts import ACCOUNTING, PAYMENTS, SETTLEMENTS
from fincore.ingestion.manifest import build_manifest

CENT = Decimal("0.01")
FEE_RATE = Decimal("0.02")

# Share of eligible payments receiving each injected case (the rest reconcile).
CASE_RATES: dict[str, float] = {
    "missing_settlement": 0.03,
    "late_settlement": 0.03,
    "amount_mismatch": 0.02,
    "missing_accounting": 0.02,
    "accounting_mismatch": 0.02,
    "ambiguous_settlement": 0.01,
    "exact_duplicate": 0.01,
    "newer_version": 0.01,
    "invalid_record": 0.01,
}
ORPHAN_RATE = 0.005
# Batches are daily: three days is past the two-day deadline, so daily runs see the
# exception open and then resolve when the data arrives.
LATE_BY_BATCHES = 3


@dataclass
class Batches:
    payments: list[list[dict]]
    settlements: list[list[dict]]
    accounting: list[list[dict]]


def _ts(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _money(value: Decimal) -> str:
    return str(value.quantize(CENT, rounding=ROUND_HALF_UP))


def _pick_case(rng: random.Random) -> str | None:
    draw = rng.random()
    cumulative = 0.0
    for case, rate in CASE_RATES.items():
        cumulative += rate
        if draw < cumulative:
            return case
    return None


def generate(
    seed: int, payments: int, batches: int, start_date: str, merchants: int
) -> tuple[Batches, list[dict]]:
    rng = random.Random(seed)
    start = datetime.fromisoformat(start_date).replace(tzinfo=timezone.utc)
    per_batch = -(-payments // batches)  # ceiling division
    out = Batches([[] for _ in range(batches)], [[] for _ in range(batches)],
                  [[] for _ in range(batches)])
    expected: list[dict] = []

    for i in range(payments):
        batch = min(i // per_batch, batches - 1)
        payment_id = f"PAY{i + 1:07d}"
        paid_at = start + timedelta(days=batch, seconds=rng.randint(0, 86_399))
        amount = Decimal(rng.randint(5_000, 2_500_000)) / 100
        status = rng.choices(["SUCCESS", "FAILED", "PENDING"], weights=[90, 6, 4])[0]
        payment = {
            "payment_id": payment_id,
            "merchant_id": f"M{rng.randint(1, merchants):04d}",
            "payment_date": _ts(paid_at),
            "amount": _money(amount),
            "currency": "MAD",
            "payment_status": status,
            "updated_at": _ts(paid_at),
        }
        out.payments[batch].append(payment)
        if status != "SUCCESS":
            continue

        case = _pick_case(rng)
        if case:
            expected.append({"payment_id": payment_id, "case": case, "batch": batch + 1})

        fee = (amount * FEE_RATE).quantize(CENT, rounding=ROUND_HALF_UP)
        net = amount - fee
        settled_at = paid_at + timedelta(hours=rng.randint(2, 40))
        settlement = {
            "settlement_id": f"STL{i + 1:07d}",
            "payment_id": payment_id,
            "settlement_date": _ts(settled_at),
            "gross_amount": _money(amount),
            "fee_amount": _money(fee),
            "net_amount": _money(net),
            "currency": "MAD",
            "settlement_status": "CONFIRMED",
            "updated_at": _ts(settled_at),
        }
        entry = {
            "entry_id": f"ACC{i + 1:07d}",
            "payment_id": payment_id,
            "posting_date": _ts(settled_at + timedelta(hours=rng.randint(1, 30))),
            "booked_amount": _money(net),
            "currency": "MAD",
            "entry_status": "POSTED",
            "updated_at": _ts(settled_at + timedelta(hours=1)),
        }
        settlement_batch = batch

        if case == "missing_settlement":
            continue
        if case == "late_settlement":
            settlement_batch = min(batch + LATE_BY_BATCHES, batches - 1)
        elif case == "amount_mismatch":
            settlement["net_amount"] = _money(net - Decimal(rng.randint(1, 5000)) / 100)
        elif case == "accounting_mismatch":
            entry["booked_amount"] = _money(net - Decimal(rng.randint(100, 10_000)) / 100)
        elif case == "ambiguous_settlement":
            twin = dict(settlement, settlement_id=f"STL{i + 1:07d}B")
            out.settlements[batch].append(twin)
        elif case == "exact_duplicate":
            out.payments[batch].append(dict(payment))
        elif case == "newer_version":
            corrected = dict(settlement, updated_at=_ts(settled_at + timedelta(hours=3)))
            out.settlements[min(batch + 1, batches - 1)].append(corrected)
        elif case == "invalid_record":
            out.settlements[batch].append(
                dict(settlement, settlement_id=f"STL{i + 1:07d}X", currency="USD")
            )

        out.settlements[settlement_batch].append(settlement)
        if case != "missing_accounting":
            out.accounting[settlement_batch].append(entry)

    orphan_count = max(1, int(payments * ORPHAN_RATE))
    for k in range(orphan_count):
        batch = rng.randrange(batches)
        at = start + timedelta(days=batch, hours=12)
        amount = Decimal(rng.randint(5_000, 500_000)) / 100
        fee = (amount * FEE_RATE).quantize(CENT, rounding=ROUND_HALF_UP)
        orphan_id = f"STL_ORPHAN{k + 1:05d}"
        out.settlements[batch].append({
            "settlement_id": orphan_id,
            "payment_id": f"PAY_UNKNOWN{k + 1:05d}",
            "settlement_date": _ts(at),
            "gross_amount": _money(amount),
            "fee_amount": _money(fee),
            "net_amount": _money(amount - fee),
            "currency": "MAD",
            "settlement_status": "CONFIRMED",
            "updated_at": _ts(at),
        })
        expected.append({"payment_id": orphan_id, "case": "orphan_settlement",
                         "batch": batch + 1})

    return out, expected


def _write_csv(path: Path, columns: list[str], rows: list[dict]) -> None:
    with open(path, "w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def _write_jsonl(path: Path, rows: list[dict]) -> None:
    with open(path, "w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, sort_keys=True) + "\n")


def write_landing(batches: Batches, expected: list[dict], out_dir: str | Path,
                  start_date: str, payments_out: str | Path | None = None) -> None:
    """Write every batch. ``payments_out`` puts payments elsewhere, to seed PostgreSQL."""
    root = Path(out_dir)
    root.mkdir(parents=True, exist_ok=True)
    start = datetime.fromisoformat(start_date).replace(tzinfo=timezone.utc)
    sources = (
        (PAYMENTS, batches.payments, "payments.csv"),
        (SETTLEMENTS, batches.settlements, "settlements.csv"),
        (ACCOUNTING, batches.accounting, "accounting.jsonl"),
    )
    for contract, per_batch, filename in sources:
        source_root = Path(payments_out) if payments_out and contract is PAYMENTS else root
        for index, rows in enumerate(per_batch, start=1):
            batch_dir = source_root / contract.source_system / f"batch_{index:04d}"
            batch_dir.mkdir(parents=True, exist_ok=True)
            path = batch_dir / filename
            if contract.file_format == "csv":
                _write_csv(path, contract.column_names, rows)
            else:
                _write_jsonl(path, rows)
            window_start = start + timedelta(days=index - 1)
            manifest = build_manifest(
                source_system=contract.source_system,
                batch_id=f"batch_{index:04d}",
                file_path=path,
                extraction_start=_ts(window_start),
                extraction_end=_ts(window_start + timedelta(days=1)),
                schema_version=contract.schema_version,
                created_at=_ts(window_start + timedelta(days=1)),
            )
            (batch_dir / "manifest.json").write_text(manifest.to_json(), encoding="utf-8")
    _write_csv(root / "expected_cases.csv", ["payment_id", "case", "batch"], expected)


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate FinCore synthetic sources.")
    parser.add_argument("--config", default="config/project.yaml")
    parser.add_argument("--out", default="data/landing")
    parser.add_argument("--payments-out",
                        help="write payments/ under this folder instead, to load PostgreSQL")
    args = parser.parse_args()
    cfg = load_config(args.config).generation
    batches, expected = generate(cfg.seed, cfg.payments, cfg.batches, cfg.start_date,
                                 cfg.merchants)
    write_landing(batches, expected, args.out, cfg.start_date, args.payments_out)
    total = sum(len(b) for b in batches.payments)
    print(f"Wrote {cfg.batches} batches ({total} payment rows) to {args.out}")


if __name__ == "__main__":
    main()
