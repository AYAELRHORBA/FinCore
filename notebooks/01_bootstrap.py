# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bootstrap the FinCore namespace
# MAGIC Creates the catalog, the medallion schemas, the landing volume and the audit tables.
# MAGIC Every statement is idempotent: the notebook can be rerun safely.

# COMMAND ----------

dbutils.widgets.text("catalog", "fincore")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
for schema in ["raw", "bronze", "silver", "gold", "audit"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.raw.landing")

# COMMAND ----------

audit_tables = {
    "pipeline_runs": """
        run_id STRING NOT NULL, started_at TIMESTAMP, finished_at TIMESTAMP,
        as_of TIMESTAMP, status STRING, error_message STRING
    """,
    "batch_registry": """
        source_system STRING NOT NULL, batch_id STRING NOT NULL, file_sha256 STRING NOT NULL,
        expected_row_count BIGINT, stage STRING, stage_status STRING,
        run_id STRING, registered_at TIMESTAMP
    """,
    "stage_metrics": """
        run_id STRING, stage STRING, source_system STRING, batch_id STRING,
        received BIGINT, accepted BIGINT, rejected BIGINT, deduplicated BIGINT,
        inserted BIGINT, updated BIGINT, elapsed_seconds DOUBLE
    """,
    "data_quality_results": """
        run_id STRING, rule_name STRING, severity STRING, observed_value STRING,
        expected_value STRING, passed BOOLEAN, checked_at TIMESTAMP
    """,
    "quarantined_records": """
        source_system STRING, source_key STRING, batch_id STRING, run_id STRING,
        reason_codes ARRAY<STRING>, raw_payload STRING, quarantined_at TIMESTAMP
    """,
}

for name, columns in audit_tables.items():
    spark.sql(f"CREATE TABLE IF NOT EXISTS {catalog}.audit.{name} ({columns}) USING DELTA")

# COMMAND ----------

display(spark.sql(f"SHOW TABLES IN {catalog}.audit"))
