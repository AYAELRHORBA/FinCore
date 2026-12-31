# Databricks notebook source
# MAGIC %md
# MAGIC # 06 - Publish
# MAGIC Copies the checked build from `gold_build` to `gold`, the schema read by the dashboard.

# COMMAND ----------

# MAGIC %run ./_setup

# COMMAND ----------

open_pipeline().publish()
