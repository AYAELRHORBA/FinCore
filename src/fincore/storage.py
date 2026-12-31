"""Delta table access.

:class:`DeltaStore` is used on Databricks: Unity Catalog tables and Spark SQL ``MERGE``.
``fincore.local`` holds a second implementation for a single machine and for CI. Both
receive the same keys and the same update condition, written with the aliases
``t`` (target) and ``s`` (source).
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING

from fincore.config import ProjectConfig

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


def merge_condition(keys: list[str]) -> str:
    return " AND ".join(f"t.{key} = s.{key}" for key in keys)


def merge_sql(target: str, source: str, keys: list[str], update_when: str | None) -> str:
    """Build a MERGE that inserts new keys and, if asked, updates matching ones."""
    lines = [
        f"MERGE INTO {target} AS t",
        f"USING {source} AS s",
        f"ON {merge_condition(keys)}",
    ]
    if update_when:
        lines.append(f"WHEN MATCHED AND {update_when} THEN UPDATE SET *")
    lines.append("WHEN NOT MATCHED THEN INSERT *")
    return "\n".join(lines)


class TableStore(ABC):
    def __init__(self, spark: SparkSession, config: ProjectConfig):
        self.spark = spark
        self.config = config

    @abstractmethod
    def exists(self, layer: str, name: str) -> bool: ...

    @abstractmethod
    def create(self, layer: str, name: str, ddl: str) -> None:
        """Create an empty table, or add the columns an existing one is missing."""

    @abstractmethod
    def read(self, layer: str, name: str) -> DataFrame: ...

    @abstractmethod
    def merge(self, layer: str, name: str, source: DataFrame, keys: list[str],
              update_when: str | None = None) -> None:
        """Upsert ``source``, which must hold at most one row per key."""

    @abstractmethod
    def replace(self, layer: str, name: str, source: DataFrame) -> None:
        """Atomically replace the content of a table."""


class DeltaStore(TableStore):
    """Unity Catalog tables on Databricks."""

    def exists(self, layer: str, name: str) -> bool:
        return self.spark.catalog.tableExists(self.config.table(layer, name))

    def create(self, layer: str, name: str, ddl: str) -> None:
        table = self.config.table(layer, name)
        self.spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({ddl}) USING DELTA")
        existing = {column.lower() for column in self.spark.table(table).columns}
        wanted = self.spark.createDataFrame([], ddl).schema
        missing = [f"{f.name} {f.dataType.simpleString()}" for f in wanted
                   if f.name.lower() not in existing]
        if missing:
            self.spark.sql(f"ALTER TABLE {table} ADD COLUMNS ({', '.join(missing)})")

    def read(self, layer: str, name: str) -> DataFrame:
        return self.spark.table(self.config.table(layer, name))

    def merge(self, layer: str, name: str, source: DataFrame, keys: list[str],
              update_when: str | None = None) -> None:
        view = f"_fincore_merge_{layer}_{name}"
        source.createOrReplaceTempView(view)
        self.spark.sql(merge_sql(self.config.table(layer, name), view, keys, update_when))

    def replace(self, layer: str, name: str, source: DataFrame) -> None:
        (source.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
         .saveAsTable(self.config.table(layer, name)))
