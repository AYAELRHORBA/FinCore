"""Reference implementation of the FinCore reconciliation rules.

This pure-Python module is the *test oracle* for the Gold reconciliation model:
it states the business rules in a readable form, runs in milliseconds in CI and
lets the deterministic acceptance scenarios be checked without a Spark cluster.
The SQL model in ``transformations/`` must produce the same statuses for the
same inputs; ``tests/unit/test_reconciliation_rules.py`` pins that behaviour.

Rules (see ``docs/reconciliation_rules.md``):

* Only SUCCESS payments are eligible. Matching is one-to-one on ``payment_id``.
* Only CONFIRMED settlements and POSTED accounting entries qualify.
* Settlement is due ``settlement_deadline_days`` after the payment; accounting
  is due ``accounting_deadline_days`` after the confirmed settlement.
  A record is overdue when ``as_of >= due_at``.
* Amounts are compared at two decimal places; the default tolerance of 0.00
  means exact equality.
* All applicable reason flags are kept; one primary status is chosen by a
  fixed precedence for reporting.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal
from enum import Enum


class Status(str, Enum):
    RECONCILED = "RECONCILED"
    PENDING_SETTLEMENT = "PENDING_SETTLEMENT"
    MISSING_SETTLEMENT = "MISSING_SETTLEMENT"
    AMOUNT_MISMATCH = "AMOUNT_MISMATCH"
    PENDING_ACCOUNTING = "PENDING_ACCOUNTING"
    MISSING_ACCOUNTING = "MISSING_ACCOUNTING"
    ACCOUNTING_MISMATCH = "ACCOUNTING_MISMATCH"
    AMBIGUOUS_MATCH = "AMBIGUOUS_MATCH"


# Highest priority first.
PRECEDENCE: tuple[Status, ...] = (
    Status.AMBIGUOUS_MATCH,
    Status.PENDING_SETTLEMENT,
    Status.MISSING_SETTLEMENT,
    Status.AMOUNT_MISMATCH,
    Status.PENDING_ACCOUNTING,
    Status.MISSING_ACCOUNTING,
    Status.ACCOUNTING_MISMATCH,
)

CENT = Decimal("0.01")


@dataclass(frozen=True)
class Payment:
    payment_id: str
    payment_date: datetime
    amount: Decimal
    payment_status: str = "SUCCESS"


@dataclass(frozen=True)
class Settlement:
    settlement_id: str
    payment_id: str
    settlement_date: datetime
    gross_amount: Decimal
    fee_amount: Decimal
    net_amount: Decimal
    settlement_status: str = "CONFIRMED"


@dataclass(frozen=True)
class AccountingEntry:
    entry_id: str
    payment_id: str
    posting_date: datetime
    booked_amount: Decimal
    entry_status: str = "POSTED"


@dataclass(frozen=True)
class Deadlines:
    settlement_days: int = 2
    accounting_days: int = 2


@dataclass
class ReconciliationResult:
    payment_id: str
    status: Status
    flags: set[Status] = field(default_factory=set)
    settlement_id: str | None = None
    entry_id: str | None = None


def _money(value: Decimal) -> Decimal:
    return Decimal(value).quantize(CENT)


def reconcile_payment(
    payment: Payment,
    settlements: list[Settlement],
    entries: list[AccountingEntry],
    as_of: datetime,
    deadlines: Deadlines = Deadlines(),
    tolerance: Decimal = Decimal("0.00"),
) -> ReconciliationResult:
    """Classify one eligible payment against its candidate records."""
    if payment.payment_status != "SUCCESS":
        raise ValueError(f"{payment.payment_id} is not an eligible payment")

    flags: set[Status] = set()
    confirmed = [s for s in settlements if s.settlement_status == "CONFIRMED"]
    posted = [e for e in entries if e.entry_status == "POSTED"]

    if len({s.settlement_id for s in confirmed}) > 1 or len(
        {e.entry_id for e in posted}
    ) > 1:
        flags.add(Status.AMBIGUOUS_MATCH)
        return ReconciliationResult(payment.payment_id, Status.AMBIGUOUS_MATCH, flags)

    settlement = confirmed[0] if confirmed else None
    entry = posted[0] if posted else None
    amount = _money(payment.amount)

    if settlement is None:
        due = payment.payment_date + timedelta(days=deadlines.settlement_days)
        flags.add(Status.MISSING_SETTLEMENT if as_of >= due else Status.PENDING_SETTLEMENT)
    else:
        gross = _money(settlement.gross_amount)
        fee = _money(settlement.fee_amount)
        net = _money(settlement.net_amount)
        if abs(gross - amount) > tolerance or abs(gross - fee - net) > tolerance:
            flags.add(Status.AMOUNT_MISMATCH)

        if entry is None:
            due = settlement.settlement_date + timedelta(days=deadlines.accounting_days)
            flags.add(
                Status.MISSING_ACCOUNTING if as_of >= due else Status.PENDING_ACCOUNTING
            )
        else:
            booked = _money(entry.booked_amount)
            expected_net = amount - fee
            if abs(booked - expected_net) > tolerance or abs(booked - net) > tolerance:
                flags.add(Status.ACCOUNTING_MISMATCH)

    primary = next((s for s in PRECEDENCE if s in flags), Status.RECONCILED)
    return ReconciliationResult(
        payment.payment_id,
        primary,
        flags,
        settlement_id=settlement.settlement_id if settlement else None,
        entry_id=entry.entry_id if entry else None,
    )


def find_orphans(
    known_payment_ids: set[str],
    settlements: list[Settlement],
    entries: list[AccountingEntry],
) -> list[tuple[str, str]]:
    """Return (source_system, record_id) for records whose payment is unknown.

    ``known_payment_ids`` must contain *all* payments, including FAILED and
    PENDING ones, so that records linked to ineligible payments are not
    mislabelled as orphans.
    """
    orphans = [
        ("settlements", s.settlement_id)
        for s in settlements
        if s.payment_id not in known_payment_ids
    ]
    orphans += [
        ("accounting", e.entry_id) for e in entries if e.payment_id not in known_payment_ids
    ]
    return orphans
