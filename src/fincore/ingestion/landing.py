"""Finds landed batches and checks them before anything is loaded."""

from __future__ import annotations

import csv
import json
from dataclasses import dataclass
from pathlib import Path

from fincore.contracts import CONTRACTS, SourceContract
from fincore.ingestion.manifest import BatchManifest, validate_manifest


@dataclass(frozen=True)
class LandedBatch:
    contract: SourceContract
    directory: Path
    manifest: BatchManifest

    @property
    def data_file(self) -> Path:
        return self.directory / self.manifest.file_path

    @property
    def key(self) -> tuple[str, str, str]:
        return (self.manifest.source_system, self.manifest.batch_id, self.manifest.file_sha256)


def _unreadable(source_system: str, batch_id: str) -> BatchManifest:
    """Placeholder that lets a batch without a usable manifest appear in the registry."""
    return BatchManifest(source_system, batch_id, "", "", "UNKNOWN", 0, "", "", "")


def discover_batches(landing: str | Path, max_batch: int | None = None) -> list[LandedBatch]:
    """List landed batches by source, then batch number.

    ``max_batch`` ignores later batches, to replay a delivery day by day.
    """
    found = []
    for name, contract in CONTRACTS.items():
        for directory in sorted((Path(landing) / name).glob("batch_*")):
            if max_batch is not None and int(directory.name.split("_")[1]) > max_batch:
                continue
            try:
                text = (directory / "manifest.json").read_text(encoding="utf-8")
                manifest = BatchManifest.from_json(text)
            except (OSError, ValueError, TypeError):
                manifest = _unreadable(name, directory.name)
            found.append(LandedBatch(contract, directory, manifest))
    return found


def check_batch(batch: LandedBatch) -> list[str]:
    """Return the reasons to refuse a batch; an empty list means it can be loaded."""
    manifest, contract = batch.manifest, batch.contract
    if manifest.file_sha256 == "UNKNOWN":
        return ["manifest missing or unreadable"]
    errors = []
    expected_identity = (contract.source_system, batch.directory.name)
    if (manifest.source_system, manifest.batch_id) != expected_identity:
        errors.append("manifest does not describe this folder")
    if manifest.schema_version != contract.schema_version:
        errors.append(f"unsupported schema version: {manifest.schema_version}")
    if Path(manifest.file_path).name != manifest.file_path or not batch.data_file.is_file():
        return errors + [f"data file not found: {manifest.file_path}"]
    errors += validate_manifest(manifest, batch.data_file)
    if contract.file_format == "csv":
        with open(batch.data_file, encoding="utf-8", newline="") as handle:
            header = next(csv.reader(handle), [])
        missing = [c for c in contract.required_columns if c not in header]
        if missing:
            errors.append(f"missing required columns: {', '.join(missing)}")
    return errors


def read_records(batch: LandedBatch) -> list[dict]:
    """Read a file as text: one dict per row, with its position and its raw payload.

    Values are kept exactly as received. Typing belongs to Silver, so that Bronze can
    always be reprocessed with corrected rules.
    """
    columns = batch.contract.column_names
    records = []

    def add(position: int, values: dict | None, payload: str) -> None:
        record = {c: None for c in columns}
        if values is not None:
            record.update({c: None if values.get(c) is None else str(values[c])
                           for c in columns})
        records.append({**record, "row_position": position, "raw_payload": payload,
                        "is_malformed": values is None})

    with open(batch.data_file, encoding="utf-8", newline="") as handle:
        if batch.contract.file_format == "csv":
            for position, row in enumerate(csv.DictReader(handle), start=1):
                payload = json.dumps({str(k): v for k, v in row.items()}, sort_keys=True)
                has_wrong_width = None in row or None in row.values()
                add(position, None if has_wrong_width else row, payload)
        else:
            lines = (line.strip() for line in handle if line.strip())
            for position, line in enumerate(lines, start=1):
                try:
                    # Numbers stay as text: a float would lose exact decimals.
                    row = json.loads(line, parse_float=str, parse_int=str)
                except ValueError:
                    row = None
                add(position, row if isinstance(row, dict) else None, line)
    return records
