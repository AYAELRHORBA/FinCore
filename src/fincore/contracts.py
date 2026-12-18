"""Source data contracts shared by generation, ingestion, validation and tests.

A contract is the single source of truth for a source system: its business key,
its required fields, their logical types and the allowed status values.
Spark DDL strings are derived from the same definitions so that local Python
code and Databricks jobs can never drift apart silently.
"""

from __future__ import annotations

from dataclasses import dataclass

SUPPORTED_CURRENCIES = frozenset({"MAD"})
MONEY_TYPE = "DECIMAL(18,2)"


@dataclass(frozen=True)
class Field:
    name: str
    logical_type: str
    required: bool = True


@dataclass(frozen=True)
class SourceContract:
    source_system: str
    file_format: str
    business_key: str
    fields: tuple[Field, ...]
    status_field: str
    allowed_statuses: frozenset[str]
    schema_version: str = "v1"

    @property
    def column_names(self) -> list[str]:
        return [f.name for f in self.fields]

    @property
    def required_columns(self) -> list[str]:
        return [f.name for f in self.fields if f.required]

    def spark_ddl(self) -> str:
        """Return a Spark DDL schema string, e.g. 'payment_id STRING, ...'."""
        return ", ".join(f"{f.name} {f.logical_type}" for f in self.fields)


PAYMENTS = SourceContract(
    source_system="payments",
    file_format="csv",
    business_key="payment_id",
    fields=(
        Field("payment_id", "STRING"),
        Field("merchant_id", "STRING"),
        Field("payment_date", "TIMESTAMP"),
        Field("amount", MONEY_TYPE),
        Field("currency", "STRING"),
        Field("payment_status", "STRING"),
        Field("updated_at", "TIMESTAMP"),
    ),
    status_field="payment_status",
    allowed_statuses=frozenset({"SUCCESS", "FAILED", "PENDING"}),
)

SETTLEMENTS = SourceContract(
    source_system="settlements",
    file_format="csv",
    business_key="settlement_id",
    fields=(
        Field("settlement_id", "STRING"),
        Field("payment_id", "STRING"),
        Field("settlement_date", "TIMESTAMP"),
        Field("gross_amount", MONEY_TYPE),
        Field("fee_amount", MONEY_TYPE),
        Field("net_amount", MONEY_TYPE),
        Field("currency", "STRING"),
        Field("settlement_status", "STRING"),
        Field("updated_at", "TIMESTAMP"),
    ),
    status_field="settlement_status",
    allowed_statuses=frozenset({"CONFIRMED", "PENDING", "FAILED"}),
)

ACCOUNTING = SourceContract(
    source_system="accounting",
    file_format="jsonl",
    business_key="entry_id",
    fields=(
        Field("entry_id", "STRING"),
        Field("payment_id", "STRING"),
        Field("posting_date", "TIMESTAMP"),
        Field("booked_amount", MONEY_TYPE),
        Field("currency", "STRING"),
        Field("entry_status", "STRING"),
        Field("updated_at", "TIMESTAMP"),
    ),
    status_field="entry_status",
    allowed_statuses=frozenset({"POSTED", "PENDING", "REVERSED"}),
)

CONTRACTS: dict[str, SourceContract] = {
    c.source_system: c for c in (PAYMENTS, SETTLEMENTS, ACCOUNTING)
}
