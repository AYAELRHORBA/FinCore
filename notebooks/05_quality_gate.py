# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Quality gate
# MAGIC Records every check in `audit.data_quality_results`. A failed blocking check stops the job
# MAGIC before publication.

# COMMAND ----------

# MAGIC %run ./_setup

# COMMAND ----------

for result in open_pipeline().quality_gate():
    print("PASS" if result.passed else result.severity.upper(), result)
