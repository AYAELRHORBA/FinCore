"""Typed project configuration loaded from YAML.

Copy ``config/project.example.yaml`` to ``config/project.yaml`` and adapt it.
Secrets never live in this file: they come from environment variables.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import yaml


@dataclass(frozen=True)
class CatalogConfig:
    catalog: str
    raw_schema: str
    bronze_schema: str
    silver_schema: str
    gold_schema: str
    audit_schema: str
    landing_volume: str


@dataclass(frozen=True)
class GenerationConfig:
    seed: int
    payments: int
    batches: int
    start_date: str
    merchants: int


@dataclass(frozen=True)
class ReconciliationConfig:
    settlement_deadline_days: int
    accounting_deadline_days: int
    amount_tolerance: str


@dataclass(frozen=True)
class ProjectConfig:
    catalog: CatalogConfig
    generation: GenerationConfig
    reconciliation: ReconciliationConfig

    def table(self, layer: str, name: str) -> str:
        """Fully qualified table name, e.g. table('silver', 'payments')."""
        schema = getattr(self.catalog, f"{layer}_schema")
        return f"{self.catalog.catalog}.{schema}.{name}"


def load_config(path: str | Path) -> ProjectConfig:
    with open(path, encoding="utf-8") as handle:
        raw = yaml.safe_load(handle)
    return ProjectConfig(
        catalog=CatalogConfig(**raw["catalog"]),
        generation=GenerationConfig(**raw["generation"]),
        reconciliation=ReconciliationConfig(**raw["reconciliation"]),
    )
