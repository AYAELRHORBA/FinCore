"""Columns of the audit tables, shared by the bootstrap notebook and the local runner."""

AUDIT_TABLES: dict[str, str] = {
    "pipeline_runs": (
        "run_id STRING, started_at TIMESTAMP, finished_at TIMESTAMP, "
        "as_of TIMESTAMP, status STRING, error_message STRING"
    ),
    "batch_registry": (
        "source_system STRING, batch_id STRING, file_sha256 STRING, "
        "expected_row_count BIGINT, stage STRING, stage_status STRING, "
        "run_id STRING, registered_at TIMESTAMP, error_message STRING"
    ),
    "stage_metrics": (
        "run_id STRING, stage STRING, source_system STRING, batch_id STRING, "
        "received BIGINT, accepted BIGINT, rejected BIGINT, deduplicated BIGINT, "
        "inserted BIGINT, updated BIGINT, elapsed_seconds DOUBLE, file_sha256 STRING"
    ),
    "data_quality_results": (
        "run_id STRING, rule_name STRING, severity STRING, observed_value STRING, "
        "expected_value STRING, passed BOOLEAN, checked_at TIMESTAMP"
    ),
    "quarantined_records": (
        "source_system STRING, source_key STRING, batch_id STRING, run_id STRING, "
        "reason_codes ARRAY<STRING>, raw_payload STRING, quarantined_at TIMESTAMP, "
        "file_sha256 STRING, row_position BIGINT"
    ),
}
