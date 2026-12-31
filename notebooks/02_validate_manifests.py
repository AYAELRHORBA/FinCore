# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Validate manifests
# MAGIC Checks the checksum, row count and columns of every landed batch and opens the run.
# MAGIC A bad batch is not loaded, and the quality gate will refuse to publish until it is delivered again.

# COMMAND ----------

# MAGIC %run ./_setup

# COMMAND ----------

failures = open_pipeline().validate_manifests()
for batch, errors in failures.items():
    print(batch, errors)
print(f"{len(failures)} rejected batch(es)")
