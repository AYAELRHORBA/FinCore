import json

from fincore.generation.generator import generate, write_landing
from fincore.ingestion.manifest import BatchManifest, validate_manifest

ARGS = dict(seed=7, payments=600, batches=3, start_date="2026-01-01", merchants=10)


def test_generation_is_deterministic():
    first, cases_a = generate(**ARGS)
    second, cases_b = generate(**ARGS)
    assert first == second
    assert cases_a == cases_b


def test_every_payment_generated_once_except_injected_duplicates():
    batches, cases = generate(**ARGS)
    rows = [p for batch in batches.payments for p in batch]
    duplicates = sum(1 for c in cases if c["case"] == "exact_duplicate")
    assert len(rows) == ARGS["payments"] + duplicates


def test_source_files_never_contain_test_labels(tmp_path):
    batches, cases = generate(**ARGS)
    write_landing(batches, cases, tmp_path, ARGS["start_date"])
    header = (tmp_path / "payments/batch_0001/payments.csv").read_text().splitlines()[0]
    assert "case" not in header
    assert (tmp_path / "expected_cases.csv").exists()


def test_manifests_validate_and_detect_tampering(tmp_path):
    batches, cases = generate(**ARGS)
    write_landing(batches, cases, tmp_path, ARGS["start_date"])
    batch_dir = tmp_path / "accounting/batch_0002"
    manifest = BatchManifest.from_json((batch_dir / "manifest.json").read_text())
    data_file = batch_dir / "accounting.jsonl"
    assert validate_manifest(manifest, data_file) == []

    with open(data_file, "a", encoding="utf-8") as handle:
        handle.write(json.dumps({"entry_id": "INJECTED"}) + "\n")
    errors = validate_manifest(manifest, data_file)
    assert any("checksum" in e for e in errors)
    assert any("row count" in e for e in errors)
