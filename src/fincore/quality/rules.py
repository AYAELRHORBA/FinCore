"""Row-level structural quality rules and their reason codes.

Structural failures (missing keys, bad types, unsupported currency, illegal
status, invalid monetary domain) send a record to quarantine with explicit
reason codes. Financial discrepancies between *valid* records are not quality
failures: they stay in Silver and surface in reconciliation.

``validate_record`` is the readable reference used by unit tests; the Silver
PySpark job applies the same rules as column expressions.
"""

from __future__ import annotations

import re
from datetime import datetime
from decimal import Decimal

from fincore.contracts import SUPPORTED_CURRENCIES, SourceContract

MISSING_REQUIRED = "MISSING_REQUIRED"
INVALID_TIMESTAMP = "INVALID_TIMESTAMP"
INVALID_DECIMAL = "INVALID_DECIMAL"
UNSUPPORTED_CURRENCY = "UNSUPPORTED_CURRENCY"
ILLEGAL_STATUS = "ILLEGAL_STATUS"
NON_POSITIVE_AMOUNT = "NON_POSITIVE_AMOUNT"
INVALID_FEE = "INVALID_FEE"
# Raised by the ingestion and Silver jobs rather than by a single-field check.
MALFORMED_RECORD = "MALFORMED_RECORD"
VERSION_CONFLICT = "VERSION_CONFLICT"

# Shared by this module and the Silver PySpark job, so both accept the same text.
# A value must fit DECIMAL(18,2) exactly: money is never rounded silently.
DECIMAL_PATTERN = r"^[+-]?[0-9]{1,16}(\.[0-9]{1,2}0*)?$"
TIMESTAMP_PATTERN = (
    r"^[0-9]{4}-[0-9]{2}-[0-9]{2}"
    r"([T ][0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?(Z|[+-][0-9]{2}:[0-9]{2})?)?$"
)

AMOUNT_FIELDS = {
    "payments": "amount",
    "settlements": "gross_amount",
    "accounting": "booked_amount",
}


def _parse_decimal(value: object) -> Decimal | None:
    text = str(value).strip()
    return Decimal(text) if re.match(DECIMAL_PATTERN, text) else None


def _parse_timestamp(value: object) -> datetime | None:
    text = str(value).strip()
    if not re.match(TIMESTAMP_PATTERN, text):
        return None
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00"))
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

    amount = _parse_decimal(record.get(AMOUNT_FIELDS[contract.source_system]))
    if amount is not None and amount <= 0:
        reasons.add(NON_POSITIVE_AMOUNT)

    if contract.source_system == "settlements":
        fee = _parse_decimal(record.get("fee_amount"))
        if fee is not None and (fee < 0 or (amount is not None and fee > amount)):
            reasons.add(INVALID_FEE)

    return sorted(reasons)
