"""The SQL and PySpark rules agree with the Python reference on generated data."""

from __future__ import annotations

import csv
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from fincore.contracts import CONTRACTS, SETTLEMENTS
from fincore.generation.generator import generate, write_landing
from fincore.quality.rules import validate_record
from fincore.reconciliation.rules import (
    AccountingEntry,
    Payment,
    Settlement,
    find_orphans,
    reconcile_payment,
)
from fincore.silver.transform import standardise

AS_OF = datetime(2026, 1, 7, 12, 0, tzinfo=timezone.utc)
ROOT = Path(__file__).resolve().parents[2]


def utc_rows(workspace, table: str) -> list[dict]:
    """Read Silver with its timestamps as UTC, whatever the time zone of the machine."""
    frame = workspace.store.read("silver", table)
    names = [c for c, kind in frame.dtypes if kind == "timestamp"]
    for name in names:
        frame = frame.withColumn(name, frame[name].cast("double"))
    rows = [r.asDict() for r in frame.collect()]
    for row in rows:
        row.update({n: datetime.fromtimestamp(row[n], timezone.utc) for n in names})
    return rows


def pick(cls, row: dict):
    return cls(**{name: row[name] for name in cls.__dataclass_fields__})


def test_gold_matches_the_reference_on_generated_data(workspace):
    batches, expected = generate(seed=42, payments=2500, batches=5,
                                 start_date="2026-01-01", merchants=40)
    write_landing(batches, expected, workspace.landing, "2026-01-01")
    workspace.run(AS_OF)

    payments = [pick(Payment, r) for r in utc_rows(workspace, "payments")]
    settlements = [pick(Settlement, r) for r in utc_rows(workspace, "settlements")]
    entries = [pick(AccountingEntry, r) for r in utc_rows(workspace, "accounting")]
    by_payment = defaultdict(lambda: ([], []))
    for s in settlements:
        by_payment[s.payment_id][0].append(s)
    for e in entries:
        by_payment[e.payment_id][1].append(e)

    reference = {}
    for p in payments:
        if p.payment_status == "SUCCESS":
            result = reconcile_payment(p, *by_payment[p.payment_id], AS_OF)
            reference[p.payment_id] = (result.status.value, {f.value for f in result.flags},
                                       result.settlement_id, result.entry_id)
    gold = {
        r["payment_id"]: (r["primary_status"], set(r["reason_flags"]), r["settlement_id"],
                          r["entry_id"])
        for r in workspace.rows("gold", "fact_transaction_reconciliation")
    }
    assert gold == reference

    orphans = find_orphans({p.payment_id for p in payments}, settlements, entries)
    found = [(r["source_system"], r["source_key"])
             for r in workspace.rows("gold", "reconciliation_exceptions",
                                     "reason = 'ORPHAN_RECORD'")]
    assert sorted(found) == sorted(orphans)

    # The injected cases, written by the generator, come out with the status they deserve.
    status_of = {
        "amount_mismatch": {"AMOUNT_MISMATCH"},
        "accounting_mismatch": {"ACCOUNTING_MISMATCH"},
        "ambiguous_settlement": {"AMBIGUOUS_MATCH"},
        "missing_settlement": {"MISSING_SETTLEMENT", "PENDING_SETTLEMENT"},
        "missing_accounting": {"MISSING_ACCOUNTING", "PENDING_ACCOUNTING"},
    }
    cases = {c["payment_id"]: c["case"] for c in expected}
    assert orphans and {k for k, c in cases.items() if c == "orphan_settlement"} \
        == {key for _, key in orphans}
    for payment_id, (status, *_) in gold.items():
        allowed = status_of.get(cases.get(payment_id), {"RECONCILED"})
        assert status in allowed, payment_id


VALID = {"settlement_id": "S", "payment_id": "P", "settlement_date": "2026-01-01T10:00:00Z",
         "gross_amount": "100.00", "fee_amount": "2.00", "net_amount": "98.00",
         "currency": "MAD", "settlement_status": "CONFIRMED",
         "updated_at": "2026-01-01T10:00:00Z"}
VALUES = ["", " ", None, "abc", "0", "-1", "1.234", "1.20000", "1e3", "NaN", "100.01",
          "99999999999999999", "2026-02-30", "2026-01-01", "2026-01-01 10:00:00+01:00",
          "2026-01-01T25:00:00Z", "mad", "USD", "MAD", "CONFIRMED"]


def test_silver_rules_match_the_python_reference(spark):
    records = [dict(VALID)]
    records += [{**VALID, name: value} for name in VALID for value in VALUES]
    records.append(dict.fromkeys(VALID))
    names = SETTLEMENTS.column_names
    ddl = ("row_position BIGINT, source_system STRING, batch_id STRING, file_sha256 STRING, "
           "raw_payload STRING, is_malformed BOOLEAN, "
           + ", ".join(f"{n} STRING" for n in names))
    frame = spark.createDataFrame(
        [(i, "settlements", "b", "h", "", False, *(r[n] for n in names))
         for i, r in enumerate(records)], ddl)
    actual = {r["row_position"]: r["reason_codes"]
              for r in standardise(frame, SETTLEMENTS).collect()}
    assert actual == {i: validate_record(r, CONTRACTS["settlements"])
                      for i, r in enumerate(records)}


def test_dashboard_queries_run_on_gold(workspace):
    import json

    batches, expected = generate(seed=1, payments=300, batches=3, start_date="2026-01-01",
                                 merchants=10)
    write_landing(batches, expected, workspace.landing, "2026-01-01")
    workspace.run(AS_OF)
    for table in ("fact_transaction_reconciliation", "agg_daily_reconciliation",
                  "reconciliation_exceptions", "exception_status_history",
                  "reconciliation_runs"):
        workspace.store.read("gold", table).createOrReplaceTempView(table)

    path = ROOT / "dashboard" / "fincore_operations.lvdash.json"
    dashboard = json.loads(path.read_text(encoding="utf-8"))
    columns = {}
    for dataset in dashboard["datasets"]:
        frame = workspace.spark.sql("".join(dataset["queryLines"]))
        assert frame.count() > 0
        columns[dataset["name"]] = set(frame.columns)
    for item in [item for page in dashboard["pages"] for item in page["layout"]]:
        for query in item["widget"].get("queries", []):
            fields = {f["name"] for f in query["query"]["fields"]}
            assert fields <= columns[query["query"]["datasetName"]], item["widget"]["name"]


def test_every_landed_row_is_accounted_for(workspace):
    batches, expected = generate(seed=7, payments=400, batches=2, start_date="2026-01-01",
                                 merchants=10)
    write_landing(batches, expected, workspace.landing, "2026-01-01")
    workspace.run(AS_OF)
    landed = 0
    for path in workspace.landing.rglob("*.*"):
        if path.name in ("payments.csv", "settlements.csv"):
            with open(path, encoding="utf-8") as handle:
                landed += sum(1 for _ in csv.reader(handle)) - 1
        elif path.suffix == ".jsonl":
            landed += len(path.read_text(encoding="utf-8").splitlines())
    metrics = workspace.rows("audit", "stage_metrics", "stage = 'silver'")
    assert sum(m["received"] for m in metrics) == landed
    assert sum(m["accepted"] + m["rejected"] + m["deduplicated"] for m in metrics) == landed
