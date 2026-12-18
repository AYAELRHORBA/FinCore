"""Row-level structural quality rules and their reason codes.

Structural failures (missing keys, bad types, unsupported currency, illegal
status, invalid monetary domain) send a record to quarantine with explicit
reason codes. Financial discrepancies between *valid* records are not quality
failures: they stay in Silver and surface in reconciliation.

``validate_record`` is the readable reference used by unit tests; the Silver
PySpark job applies the same rules as column expressions.
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal, InvalidOperation

from fincore.contracts import SUPPORTED_CURRENCIES, SourceContract

MISSING_REQUIRED = "MISSING_REQUIRED"
INVALID_TIMESTAMP = "INVALID_TIMESTAMP"
INVALID_DECIMAL = "INVALID_DECIMAL"
UNSUPPORTED_CURRENCY = "UNSUPPORTED_CURRENCY"
ILLEGAL_STATUS = "ILLEGAL_STATUS"
NON_POSITIVE_AMOUNT = "NON_POSITIVE_AMOUNT"
INVALID_FEE = "INVALID_FEE"


def _parse_decimal(value: object) -> Decimal | None:
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    return number if number.is_finite() else None


def _parse_timestamp(value: object) -> datetime | None:
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None


def validate_record(record: dict, contract: SourceContract) -> list[str]:
    """Return sorted reason codes; an empty list means the record is valid."""
    reasons: set[str] = set()

    for field in contract.fields:
        value = record.get(field.name)
        if value is None or str(value).strip() == "":
            if field.required:
                reasons.add(f"{MISSING_REQUIRED}:{field.name}")
            continue
        if field.logical_type == "TIMESTAMP" and _parse_timestamp(value) is None:
            reasons.add(f"{INVALID_TIMESTAMP}:{field.name}")
        if field.logical_type.startswith("DECIMAL") and _parse_decimal(value) is None:
            reasons.add(f"{INVALID_DECIMAL}:{field.name}")

    currency = record.get("currency")
    if currency and currency not in SUPPORTED_CURRENCIES:
        reasons.add(UNSUPPORTED_CURRENCY)

    status = record.get(contract.status_field)
    if status and status not in contract.allowed_statuses:
        reasons.add(ILLEGAL_STATUS)

    amount_field = {
        "payments": "amount",
        "settlements": "gross_amount",
        "accounting": "booked_amount",
    }[contract.source_system]
    amount = _parse_decimal(record.get(amount_field))
    if amount is not None and amount <= 0:
        reasons.add(NON_POSITIVE_AMOUNT)

    if contract.source_system == "settlements":
        fee = _parse_decimal(record.get("fee_amount"))
        if fee is not None and (fee < 0 or (amount is not None and fee > amount)):
            reasons.add(INVALID_FEE)

    return sorted(reasons)
