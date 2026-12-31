# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Bronze ingestion
# MAGIC Appends the raw rows of each new batch. A row already loaded is skipped.

# COMMAND ----------

# MAGIC %run ./_setup

# COMMAND ----------

for metrics in open_pipeline().bronze_ingest():
    print(metrics)
