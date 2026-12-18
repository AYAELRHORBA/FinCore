"""Batch manifests: immutable identity and integrity checks for landed files.

Every file delivered to the landing volume is accompanied by a manifest.
Bronze ingestion refuses a batch whose checksum or row count does not match,
and uses ``(source_system, batch_id, file_sha256)`` to make replays idempotent.
"""

from __future__ import annotations

import csv
import hashlib
import json
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path


@dataclass(frozen=True)
class BatchManifest:
    source_system: str
    batch_id: str
    schema_version: str
    file_path: str
    file_sha256: str
    expected_row_count: int
    extraction_start: str
    extraction_end: str
    created_at: str

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=2, sort_keys=True)

    @classmethod
    def from_json(cls, text: str) -> BatchManifest:
        return cls(**json.loads(text))


def sha256_of(path: str | Path, chunk_size: int = 1 << 20) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(chunk_size), b""):
            digest.update(chunk)
    return digest.hexdigest()


def count_rows(path: str | Path) -> int:
    """Count data rows: CSV excludes its header, JSON Lines counts non-empty lines."""
    path = Path(path)
    with open(path, encoding="utf-8", newline="") as handle:
        if path.suffix == ".csv":
            return max(sum(1 for _ in csv.reader(handle)) - 1, 0)
        return sum(1 for line in handle if line.strip())


def build_manifest(
    source_system: str,
    batch_id: str,
    file_path: str | Path,
    extraction_start: str,
    extraction_end: str,
    schema_version: str = "v1",
    created_at: str | None = None,
) -> BatchManifest:
    return BatchManifest(
        source_system=source_system,
        batch_id=batch_id,
        schema_version=schema_version,
        file_path=Path(file_path).name,
        file_sha256=sha256_of(file_path),
        expected_row_count=count_rows(file_path),
        extraction_start=extraction_start,
        extraction_end=extraction_end,
        created_at=created_at or datetime.now(timezone.utc).isoformat(),
    )


def validate_manifest(manifest: BatchManifest, file_path: str | Path) -> list[str]:
    """Return a list of integrity errors; an empty list means the batch is valid."""
    errors = []
    actual_hash = sha256_of(file_path)
    if actual_hash != manifest.file_sha256:
        errors.append(f"checksum mismatch: expected {manifest.file_sha256}, got {actual_hash}")
    actual_rows = count_rows(file_path)
    if actual_rows != manifest.expected_row_count:
        errors.append(
            f"row count mismatch: expected {manifest.expected_row_count}, got {actual_rows}"
        )
    return errors
