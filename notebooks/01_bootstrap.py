# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bootstrap the FinCore namespace
# MAGIC Creates the catalog, the schemas, the landing volume and the audit, Bronze and Silver tables.
# MAGIC Every statement is idempotent: the notebook can be rerun safely, and it adds any column
# MAGIC that an older version of the audit tables is missing.

# COMMAND ----------

# MAGIC %run ./_setup

# COMMAND ----------

names = config.catalog
if not spark.sql(f"SHOW CATALOGS LIKE '{names.catalog}'").count():
    spark.sql(f"CREATE CATALOG {names.catalog}")
for schema in [names.raw_schema, names.bronze_schema, names.silver_schema,
               names.gold_build_schema, names.gold_schema, names.audit_schema]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {names.catalog}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {names.catalog}.{names.raw_schema}.landing")

# COMMAND ----------

from fincore.pipeline import create_tables

create_tables(store)

# COMMAND ----------

display(spark.sql(f"SHOW TABLES IN {names.catalog}.{names.audit_schema}"))
