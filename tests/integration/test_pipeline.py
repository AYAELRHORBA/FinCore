"""The reliability guarantees listed in the README, checked on the real pipeline."""

from __future__ import annotations

import pytest

import fincore.silver.job as silver_job
from fincore.quality.gate import QualityGateError
from tests.integration.conftest import day, entry, payment, settlement

STATE_COLUMNS = ("source_system", "source_key", "reason", "state", "first_seen_at",
                 "last_seen_at", "resolved_at")


def snapshot(workspace) -> tuple:
    """Everything a user can see in Gold, without technical columns."""
    fact = sorted(map(str, workspace.rows("gold", "fact_transaction_reconciliation")))
    daily = sorted(map(str, workspace.rows("gold", "agg_daily_reconciliation")))
    states = sorted(str([r[c] for c in STATE_COLUMNS])
                    for r in workspace.rows("gold", "reconciliation_exceptions"))
    return fact, daily, states, workspace.transitions()


def test_replaying_a_batch_changes_nothing(workspace):
    workspace.land(1, payments=[payment(), payment("P2")], settlements=[settlement()],
                   accounting=[entry()])
    workspace.run(day(3))
    before = snapshot(workspace)

    workspace.run(day(3), replay=True)

    assert snapshot(workspace) == before
    assert len(workspace.rows("bronze", "payments")) == 2
    replayed = workspace.rows("audit", "stage_metrics",
                              "run_id = 'run-2' AND source_system = 'payments'")
    assert {(m["stage"], m["received"], m["accepted"], m["deduplicated"])
            for m in replayed} == {("bronze", 2, 0, 2), ("silver", 2, 0, 2)}


def test_same_rows_in_another_batch_are_exact_duplicates(workspace):
    workspace.land(1, payments=[payment(), payment()])
    workspace.land(2, payments=[payment()])
    workspace.run(day(1))
    assert len(workspace.rows("bronze", "payments")) == 3
    assert len(workspace.rows("silver", "payments")) == 1
    assert workspace.rows("audit", "quarantined_records") == []


def test_older_version_is_ignored_and_newer_one_applied(workspace):
    workspace.land(1, payments=[payment(amount="500.00", version=day(1))])
    workspace.land(2, payments=[payment(amount="400.00", version=day(0.5))])
    workspace.run(day(1))
    assert str(workspace.rows("silver", "payments")[0]["amount"]) == "500.00"

    workspace.land(3, payments=[payment(amount="600.00", version=day(1.5))])
    workspace.run(day(1.6))
    assert str(workspace.rows("silver", "payments")[0]["amount"]) == "600.00"


def test_equal_version_conflict_is_flagged_and_never_applied(workspace):
    workspace.land(1, payments=[payment(amount="500.00")])
    workspace.land(2, payments=[payment(amount="501.00")])
    workspace.land(3, payments=[payment("P2", amount="1.00"), payment("P2", amount="2.00")])
    workspace.run(day(1))

    assert [(r["payment_id"], str(r["amount"])) for r in workspace.rows("silver", "payments")] \
        == [("P1", "500.00")]
    conflicts = workspace.rows("audit", "quarantined_records")
    assert sorted(r["source_key"] for r in conflicts) == ["P1", "P2", "P2"]
    assert all(r["reason_codes"] == ["VERSION_CONFLICT"] for r in conflicts)


def test_invalid_newer_record_never_overwrites_the_accepted_one(workspace):
    workspace.land(1, payments=[payment()], settlements=[settlement()], accounting=[entry()])
    workspace.land(2, settlements=[settlement(currency="USD", version=day(1)),
                                   settlement("S2", gross="abc", fee="-1")])
    workspace.run(day(3))

    assert workspace.statuses() == {"P1": "RECONCILED"}
    rejected = {r["source_key"]: r["reason_codes"]
                for r in workspace.rows("audit", "quarantined_records")}
    assert rejected == {"S1": ["UNSUPPORTED_CURRENCY"],
                        "S2": ["INVALID_DECIMAL:gross_amount", "INVALID_FEE"]}


def test_time_only_run_moves_pending_to_missing(workspace):
    workspace.land(1, payments=[payment()])
    workspace.run(day(1.9))
    assert workspace.statuses() == {"P1": "PENDING_SETTLEMENT"}
    assert workspace.exceptions() == {}

    workspace.run(day(2))
    assert workspace.statuses() == {"P1": "MISSING_SETTLEMENT"}
    assert workspace.exceptions() == {("P1", "MISSING_SETTLEMENT"): "OPEN"}


def test_exception_is_resolved_by_late_data_then_reopened(workspace):
    workspace.land(1, payments=[payment()])
    workspace.run(day(3))
    workspace.run(day(4))
    workspace.land(2, settlements=[settlement()], accounting=[entry()])
    workspace.run(day(5))
    assert workspace.statuses() == {"P1": "RECONCILED"}
    [resolved] = workspace.rows("gold", "reconciliation_exceptions")
    dates = [resolved[c].day for c in ("first_seen_at", "last_seen_at", "resolved_at")]
    assert (resolved["state"], dates) == ("RESOLVED", [4, 5, 6])

    # The acquirer cancels the settlement: the same exception opens again.
    workspace.land(3, settlements=[settlement(status="FAILED", version=day(5))])
    workspace.run(day(6))
    [reopened] = workspace.rows("gold", "reconciliation_exceptions")
    assert (reopened["exception_id"], reopened["state"], reopened["resolved_at"]) \
        == (resolved["exception_id"], "OPEN", None)
    history = [("MISSING_SETTLEMENT", None, "OPEN"), ("MISSING_SETTLEMENT", "OPEN", "RESOLVED"),
               ("MISSING_SETTLEMENT", "RESOLVED", "OPEN")]
    assert workspace.transitions() == history

    workspace.run(day(6))
    assert workspace.transitions() == history


def test_orphans_ineligible_records_and_ambiguous_matches(workspace):
    workspace.land(
        1,
        payments=[payment(), payment("P2", status="FAILED")],
        settlements=[settlement(), settlement("S1B"), settlement("S2", "P2"),
                     settlement("S3", "UNKNOWN")],
        accounting=[entry()],
    )
    workspace.run(day(3))
    fact = workspace.rows("gold", "fact_transaction_reconciliation")
    assert [(r["payment_id"], r["primary_status"], r["settlement_id"]) for r in fact] \
        == [("P1", "AMBIGUOUS_MATCH", None)]
    assert workspace.exceptions() == {
        ("P1", "AMBIGUOUS_MATCH"): "OPEN",
        ("S2", "INELIGIBLE_PAYMENT"): "OPEN",
        ("S3", "ORPHAN_RECORD"): "OPEN",
    }


def test_rerun_after_a_crash_between_write_and_checkpoint(workspace, monkeypatch):
    workspace.land(1, payments=[payment(), payment("P2", amount="-5.00")],
                   settlements=[settlement()], accounting=[entry()])

    def crash(*args, **kwargs):
        raise ConnectionError("cluster lost")

    # The rows are already merged when the metrics, then the checkpoint, are written.
    with monkeypatch.context() as patch:
        patch.setattr(silver_job, "StageMetrics", crash)
        with pytest.raises(ConnectionError):
            workspace.run(day(3))
    assert len(workspace.rows("silver", "payments")) == 1
    assert workspace.rows("audit", "batch_registry", "stage = 'silver'") == []
    [failed] = workspace.rows("audit", "pipeline_runs")
    assert (failed["status"], failed["error_message"]) \
        == ("FAILED", "ConnectionError: cluster lost")

    workspace.run(day(3))
    assert workspace.statuses() == {"P1": "RECONCILED"}
    assert len(workspace.rows("silver", "payments")) == 1
    assert len(workspace.rows("audit", "quarantined_records")) == 1
    assert len(workspace.rows("audit", "batch_registry", "stage = 'silver'")) == 3


def test_corrupted_batch_blocks_publication_until_it_is_fixed(workspace):
    workspace.land(1, payments=[payment()], settlements=[settlement()], accounting=[entry()])
    workspace.run(day(1))
    published = snapshot(workspace)

    workspace.land(2, payments=[payment("P2")])
    data_file = workspace.landing / "payments" / "batch_0002" / "payments.csv"
    good = data_file.read_bytes()
    data_file.write_bytes(good.replace(b"1000.00", b"9000.00"))
    with pytest.raises(QualityGateError, match="landed_batches_valid"):
        workspace.run(day(3))
    assert snapshot(workspace) == published
    [failure] = workspace.rows("audit", "batch_registry", "stage_status = 'FAILED'")
    assert "checksum mismatch" in failure["error_message"]
    assert workspace.rows("audit", "data_quality_results",
                          "rule_name = 'landed_batches_valid' AND NOT passed")

    data_file.write_bytes(good)
    workspace.run(day(3))
    assert workspace.statuses() == {"P1": "RECONCILED", "P2": "MISSING_SETTLEMENT"}


def test_a_run_cannot_go_back_in_time(workspace):
    workspace.land(1, payments=[payment()])
    workspace.run(day(3))
    with pytest.raises(ValueError, match="earlier than the last evaluated run"):
        workspace.run(day(1))


def test_nothing_is_published_without_payments(workspace):
    workspace.land(1, settlements=[settlement()], accounting=[entry()])
    with pytest.raises(QualityGateError, match="bronze_payments_not_empty"):
        workspace.run(day(1))
    assert not workspace.store.exists("gold", "fact_transaction_reconciliation")
