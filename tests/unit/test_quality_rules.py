from fincore.contracts import PAYMENTS, SETTLEMENTS
from fincore.quality.rules import validate_record

VALID_PAYMENT = {
    "payment_id": "P1",
    "merchant_id": "M0001",
    "payment_date": "2026-01-01T10:00:00Z",
    "amount": "100.00",
    "currency": "MAD",
    "payment_status": "SUCCESS",
    "updated_at": "2026-01-01T10:00:00Z",
}


def test_valid_payment_has_no_reasons():
    assert validate_record(VALID_PAYMENT, PAYMENTS) == []


def test_missing_key_and_bad_values_are_all_reported():
    record = dict(VALID_PAYMENT, payment_id="", amount="abc", currency="USD",
                  payment_status="DONE")
    assert validate_record(record, PAYMENTS) == [
        "ILLEGAL_STATUS",
        "INVALID_DECIMAL:amount",
        "MISSING_REQUIRED:payment_id",
        "UNSUPPORTED_CURRENCY",
    ]


def test_fee_greater_than_gross_is_invalid_but_net_mismatch_is_not_a_quality_issue():
    settlement = {
        "settlement_id": "S1", "payment_id": "P1",
        "settlement_date": "2026-01-01T12:00:00Z", "gross_amount": "100.00",
        "fee_amount": "150.00", "net_amount": "1.00", "currency": "MAD",
        "settlement_status": "CONFIRMED", "updated_at": "2026-01-01T12:00:00Z",
    }
    assert validate_record(settlement, SETTLEMENTS) == ["INVALID_FEE"]
    settlement["fee_amount"] = "2.00"  # net 1.00 != 98.00: reconciliation, not quarantine
    assert validate_record(settlement, SETTLEMENTS) == []
