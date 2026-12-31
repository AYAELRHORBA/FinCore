# Databricks notebook source
# MAGIC %md
# MAGIC # 90 - Record a failed run
# MAGIC Runs only when a task has failed. It covers the dbt task, which cannot write to
# MAGIC `audit.pipeline_runs` itself. It then fails on purpose, so that the job run stays red.

# COMMAND ----------

# MAGIC %run ./_setup

# COMMAND ----------

from fincore.audit.log import FAILED

audit = open_pipeline().audit
run = store.read("audit", "pipeline_runs").where(f"run_id = '{audit.run_id}'").first()
if run is None or run["status"] != FAILED:
    audit.finish_run(FAILED, "A task failed outside the Python stages: see the job run")
raise RuntimeError("The pipeline failed: see the first failed task of this job run")
