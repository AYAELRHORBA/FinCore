"""Run the whole pipeline on one machine, without Databricks.

    python -m fincore.local --as-of 2026-01-08T00:00:00Z

It uses the same Python stages and the same dbt project as the Lakeflow job. Only the
storage differs: Delta tables in ``data/lakehouse`` instead of Unity Catalog. It needs
Java 17 or 21 and ``pip install -e ".[local]"``. The integration tests use this module.
"""

from __future__ import annotations

import argparse
import io
import json
import os
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING

from fincore.audit.log import FAILED, CheckResult
from fincore.config import ProjectConfig, load_config
from fincore.contracts import CONTRACTS
from fincore.pipeline import Pipeline, parse_as_of
from fincore.storage import TableStore, merge_condition

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

DBT_PROJECT = Path(__file__).resolve().parents[2] / "transformations"


def local_spark(root: str | Path) -> SparkSession:
    from pyspark.sql import SparkSession

    root = Path(root).resolve()
    spark = (
        SparkSession.builder.master("local[2]").appName("fincore-local")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.warehouse.dir", str(root / "warehouse"))
        .config("spark.hadoop.javax.jdo.option.ConnectionURL",
                f"jdbc:derby:;databaseName={root / 'metastore'};create=true")
        .enableHiveSupport().getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


class LocalDeltaStore(TableStore):
    """Delta tables under ``root/<layer>/<table>``, written with the deltalake library.

    dbt works on Spark tables, so Silver is exposed to it before the build, and the
    ``gold_build`` layer is read from the tables that dbt writes.
    """

    def __init__(self, spark: SparkSession, config: ProjectConfig, root: str | Path):
        super().__init__(spark, config)
        self.root = Path(root)

    def _path(self, layer: str, name: str) -> str:
        return str(self.root / layer / name)

    @staticmethod
    def _arrow(source: DataFrame):
        # Going through Parquet normalises Arrow buffers that Spark leaves empty and
        # that the deltalake writer cannot read.
        import pyarrow.parquet as pq

        buffer = io.BytesIO()
        pq.write_table(source.toArrow(), buffer)
        buffer.seek(0)
        return pq.read_table(buffer)

    def exists(self, layer: str, name: str) -> bool:
        from deltalake import DeltaTable

        if layer == "gold_build":
            return self.spark.catalog.tableExists(f"gold_build.{name}")
        return DeltaTable.is_deltatable(self._path(layer, name))

    def create(self, layer: str, name: str, ddl: str) -> None:
        if not self.exists(layer, name):
            self.replace(layer, name, self.spark.createDataFrame([], ddl))

    def read(self, layer: str, name: str) -> DataFrame:
        from deltalake import DeltaTable
        from pyspark.sql.types import StructType

        if layer == "gold_build":
            return self.spark.table(f"gold_build.{name}")
        table = DeltaTable(self._path(layer, name))
        schema = StructType.fromJson(json.loads(table.schema().to_json()))
        files = table.file_uris()
        if not files:
            return self.spark.createDataFrame([], schema)
        return self.spark.read.schema(schema).parquet(*files)

    def merge(self, layer: str, name: str, source: DataFrame, keys: list[str],
              update_when: str | None = None) -> None:
        from deltalake import DeltaTable

        builder = DeltaTable(self._path(layer, name)).merge(
            self._arrow(source), merge_condition(keys), source_alias="s", target_alias="t"
        )
        if update_when:
            builder = builder.when_matched_update_all(predicate=update_when)
        builder.when_not_matched_insert_all().execute()

    def replace(self, layer: str, name: str, source: DataFrame) -> None:
        from deltalake import write_deltalake

        write_deltalake(self._path(layer, name), self._arrow(source), mode="overwrite",
                        schema_mode="overwrite")

    def expose_silver(self) -> None:
        self.spark.sql("CREATE DATABASE IF NOT EXISTS silver")
        for name in CONTRACTS:
            (self.read("silver", name).write.mode("overwrite").format("parquet")
             .saveAsTable(f"silver.{name}"))


def build_gold(store: LocalDeltaStore, pipeline: Pipeline) -> None:
    """Run ``dbt build`` on the local Spark session and record the test results."""
    from dbt.cli.main import dbtRunner

    store.expose_silver()
    profiles = store.root / "dbt"
    profiles.mkdir(parents=True, exist_ok=True)
    (profiles / "profiles.yml").write_text(
        "fincore:\n  target: local\n  outputs:\n    local:\n      type: spark\n"
        "      method: session\n      host: localhost\n      schema: gold_build\n"
        "      threads: 1\n", encoding="utf-8")
    rules = store.config.reconciliation
    variables = {
        "as_of": pipeline.audit.as_of.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "settlement_deadline_days": rules.settlement_deadline_days,
        "accounting_deadline_days": rules.accounting_deadline_days,
        "amount_tolerance": rules.amount_tolerance,
    }
    os.environ.setdefault("DBT_SEND_ANONYMOUS_USAGE_STATS", "false")
    outcome = dbtRunner().invoke([
        "build", "--quiet", "--project-dir", str(DBT_PROJECT), "--profiles-dir",
        str(profiles), "--target-path", str(profiles / "target"), "--log-path",
        str(profiles / "logs"), "--vars", json.dumps(variables),
    ])
    results = getattr(outcome.result, "results", None) or []
    pipeline.audit.record_checks([
        CheckResult(f"dbt:{r.node.name}", str(r.node.config.severity).lower(),
                    str(r.failures if r.failures is not None else r.status), "0",
                    r.status == "pass")
        for r in results if r.node.resource_type == "test"
    ])
    if not outcome.success:
        problems = [f"{r.node.name}: {r.message}" for r in results
                    if r.status in ("error", "fail")]
        error = f"dbt build failed: {'; '.join(problems) or outcome.exception}"
        pipeline.audit.finish_run(FAILED, error)
        raise RuntimeError(error)


def run_pipeline(store: LocalDeltaStore, landing: str | Path, as_of: datetime,
                 run_id: str | None = None, max_batch: int | None = None,
                 replay: bool = False) -> Pipeline:
    run_id = run_id or f"local-{datetime.now():%Y%m%d%H%M%S%f}"
    pipeline = Pipeline(store, landing, run_id, as_of, max_batch, replay)
    pipeline.validate_manifests()
    pipeline.bronze_ingest()
    pipeline.silver_merge()
    build_gold(store, pipeline)
    pipeline.quality_gate()
    pipeline.publish()
    return pipeline


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the FinCore pipeline locally.")
    parser.add_argument("--config", default="config/project.yaml")
    parser.add_argument("--landing", default="data/landing")
    parser.add_argument("--root", default="data/lakehouse")
    parser.add_argument("--as-of", required=True, help="evaluation time, UTC")
    parser.add_argument("--max-batch", type=int, help="ignore batches after this number")
    parser.add_argument("--replay", action="store_true", help="process finished batches again")
    args = parser.parse_args()
    root = Path(args.root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    store = LocalDeltaStore(local_spark(root), load_config(args.config), root)
    pipeline = run_pipeline(store, args.landing, parse_as_of(args.as_of),
                            max_batch=args.max_batch, replay=args.replay)
    print(f"Run {pipeline.audit.run_id} published. Payments by status:")
    (store.read("gold", "fact_transaction_reconciliation").groupBy("primary_status").count()
     .orderBy("count", ascending=False).show(truncate=False))


if __name__ == "__main__":
    main()
