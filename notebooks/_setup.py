# Databricks notebook source
# MAGIC %md
# MAGIC Shared by the other notebooks through `%run`: job parameters, configuration and `pipeline`.
# MAGIC The logic itself is in `src/fincore`.

# COMMAND ----------

import os
import sys
from datetime import datetime, timezone

root = os.path.dirname(os.getcwd())
sys.path.insert(0, os.path.join(root, "src"))

# COMMAND ----------

dbutils.widgets.text("catalog", "fincore")
dbutils.widgets.text("as_of", "")
dbutils.widgets.text("run_id", "")
dbutils.widgets.text("max_batch", "")
dbutils.widgets.dropdown("replay", "false", ["false", "true"])

# COMMAND ----------

from fincore.config import load_config
from fincore.pipeline import Pipeline, parse_as_of
from fincore.storage import DeltaStore

spark.conf.set("spark.sql.session.timeZone", "UTC")

config_file = os.path.join(root, "config", "project.yaml")
if not os.path.exists(config_file):
    config_file = os.path.join(root, "config", "project.example.yaml")
config = load_config(config_file, catalog=dbutils.widgets.get("catalog"))
store = DeltaStore(spark, config)


def open_pipeline() -> Pipeline:
    """Every task of one job run builds the same pipeline from the job parameters."""
    max_batch = dbutils.widgets.get("max_batch")
    return Pipeline(
        store,
        landing=config.catalog.landing_volume,
        run_id=dbutils.widgets.get("run_id") or f"manual-{datetime.now(timezone.utc):%Y%m%d%H%M%S}",
        as_of=parse_as_of(dbutils.widgets.get("as_of")),
        max_batch=int(max_batch) if max_batch else None,
        replay=dbutils.widgets.get("replay") == "true",
    )
