"""Deterministic acceptance scenarios for the reconciliation rules."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal as D

import pytest

from fincore.reconciliation.rules import (
    AccountingEntry,
    Payment,
    Settlement,
    Status,
    find_orphans,
    reconcile_payment,
)

T0 = datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc)


def pay(amount="1000.00", pid="P1"):
    return Payment(pid, T0, D(amount))


def stl(gross="1000.00", fee="20.00", net="980.00", sid="S1", pid="P1", at=T0):
    return Settlement(sid, pid, at + timedelta(hours=6), D(gross), D(fee), D(net))


def acc(booked="980.00", eid="A1", pid="P1"):
    return AccountingEntry(eid, pid, T0 + timedelta(hours=12), D(booked))


def test_fully_matched_payment_is_reconciled():
    result = reconcile_payment(pay(), [stl()], [acc()], as_of=T0 + timedelta(days=1))
    assert result.status is Status.RECONCILED
    assert result.flags == set()


def test_missing_settlement_is_pending_before_deadline_then_missing():
    before = reconcile_payment(pay(), [], [], as_of=T0 + timedelta(days=1))
    after = reconcile_payment(pay(), [], [], as_of=T0 + timedelta(days=2))
    assert before.status is Status.PENDING_SETTLEMENT
    assert after.status is Status.MISSING_SETTLEMENT  # boundary: as_of >= due_at


def test_late_settlement_and_accounting_reconcile():
    result = reconcile_payment(pay(), [stl()], [acc()], as_of=T0 + timedelta(days=5))
    assert result.status is Status.RECONCILED


def test_net_inconsistent_with_gross_minus_fee_is_amount_mismatch():
    result = reconcile_payment(
        pay("750.00"), [stl("750.00", "15.00", "725.00")], [acc("735.00")],
        as_of=T0 + timedelta(days=1),
    )
    assert result.status is Status.AMOUNT_MISMATCH


def test_booked_amount_differs_from_net_is_accounting_mismatch():
    result = reconcile_payment(
        pay("2000.00"), [stl("2000.00", "40.00", "1960.00")], [acc("1900.00")],
        as_of=T0 + timedelta(days=1),
    )
    assert result.status is Status.ACCOUNTING_MISMATCH


def test_missing_accounting_pending_then_missing():
    settled = stl()
    due = settled.settlement_date + timedelta(days=2)
    before = reconcile_payment(pay(), [settled], [], as_of=due - timedelta(seconds=1))
    after = reconcile_payment(pay(), [settled], [], as_of=due)
    assert before.status is Status.PENDING_ACCOUNTING
    assert after.status is Status.MISSING_ACCOUNTING


def test_multiple_confirmed_settlements_are_ambiguous():
    result = reconcile_payment(
        pay(), [stl(sid="S1"), stl(sid="S2")], [acc()], as_of=T0 + timedelta(days=1)
    )
    assert result.status is Status.AMBIGUOUS_MATCH


def test_all_flags_kept_when_several_discrepancies_coexist():
    result = reconcile_payment(
        pay("750.00"), [stl("750.00", "15.00", "725.00")], [acc("700.00")],
        as_of=T0 + timedelta(days=1),
    )
    assert result.status is Status.AMOUNT_MISMATCH
    assert Status.ACCOUNTING_MISMATCH in result.flags


def test_non_confirmed_settlement_does_not_qualify():
    pending = Settlement("S1", "P1", T0, D("1000"), D("20"), D("980"), "PENDING")
    result = reconcile_payment(pay(), [pending], [], as_of=T0 + timedelta(days=3))
    assert result.status is Status.MISSING_SETTLEMENT


def test_ineligible_payment_is_rejected():
    with pytest.raises(ValueError):
        reconcile_payment(Payment("P9", T0, D("10"), "FAILED"), [], [], as_of=T0)


def test_orphans_detected_but_ineligible_payments_are_not_orphans():
    settlements = [stl(pid="P1"), stl(sid="S9", pid="UNKNOWN"), stl(sid="S8", pid="PF")]
    orphans = find_orphans({"P1", "PF"}, settlements, [acc(eid="A9", pid="UNKNOWN")])
    assert orphans == [("settlements", "S9"), ("accounting", "A9")]
