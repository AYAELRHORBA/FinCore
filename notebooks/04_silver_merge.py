# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Silver merge
# MAGIC Types and validates the rows, quarantines the bad ones, then merges the newest versions.

# COMMAND ----------

# MAGIC %run ./_setup

# COMMAND ----------

for metrics in open_pipeline().silver_merge():
    print(metrics)
