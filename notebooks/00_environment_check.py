# Databricks notebook source
print("FinCore environment initialized")
print("Spark version:", spark.version)

# COMMAND ----------

from decimal import Decimal

data = [
    ("PAY001", "M001", Decimal("1000.00"), "SUCCESS"),
    ("PAY002", "M002", Decimal("500.00"), "FAILED"),
    ("PAY003", "M001", Decimal("750.00"), "SUCCESS"),
    ("PAY004", "M003", Decimal("2000.00"), "PENDING"),
    ("PAY005", "M002", Decimal("300.00"), "SUCCESS")
]

schema = """
    payment_id STRING,
    merchant_id STRING,
    amount DECIMAL(18,2),
    status STRING
"""

df = spark.createDataFrame(data, schema=schema)

display(df)

# COMMAND ----------

df.printSchema()


# COMMAND ----------

print("Total rows:", df.count())
print("Columns:", df.columns)

# COMMAND ----------

from pyspark.sql import functions as F

successful_payments = df.filter(
    F.col("status") == "SUCCESS"
)

display(successful_payments)



# COMMAND ----------

merchant_summary = (
    successful_payments
    .groupBy("merchant_id")
    .agg(
        F.count("*").alias("payment_count"),
        F.sum("amount").alias("total_amount")
    )
)

display(merchant_summary)

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW CATALOGS;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT current_catalog(), current_schema();

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS fincore;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS fincore.sandbox;

# COMMAND ----------

(
    df.write
    .format("delta")
    .mode("ignore")
    .saveAsTable("fincore.sandbox.payments_demo")
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM fincore.sandbox.payments_demo;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL fincore.sandbox.payments_demo;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY fincore.sandbox.payments_demo;

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO fincore.sandbox.payments_demo AS target
# MAGIC
# MAGIC USING (
# MAGIC     SELECT
# MAGIC         'PAY004' AS payment_id,
# MAGIC         'M003' AS merchant_id,
# MAGIC         CAST(2000.00 AS DECIMAL(18,2)) AS amount,
# MAGIC         'SUCCESS' AS status
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         'PAY006',
# MAGIC         'M002',
# MAGIC         CAST(400.00 AS DECIMAL(18,2)),
# MAGIC         'SUCCESS'
# MAGIC ) AS source
# MAGIC
# MAGIC ON target.payment_id = source.payment_id
# MAGIC
# MAGIC WHEN MATCHED AND target.status <> source.status THEN
# MAGIC     UPDATE SET target.status = source.status
# MAGIC
# MAGIC WHEN NOT MATCHED THEN
# MAGIC     INSERT (payment_id, merchant_id, amount, status)
# MAGIC     VALUES (
# MAGIC         source.payment_id,
# MAGIC         source.merchant_id,
# MAGIC         source.amount,
# MAGIC         source.status
# MAGIC     );

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM fincore.sandbox.payments_demo
# MAGIC ORDER BY payment_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_records,
# MAGIC     COUNT(DISTINCT payment_id) AS unique_payments
# MAGIC FROM fincore.sandbox.payments_demo;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY fincore.sandbox.payments_demo;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM fincore.sandbox.payments_demo VERSION AS OF 0
# MAGIC ORDER BY payment_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_records,
# MAGIC     COUNT(DISTINCT payment_id) AS unique_payments,
# MAGIC     SUM(amount) AS total_amount,
# MAGIC     SUM(
# MAGIC         CASE WHEN status = 'SUCCESS'
# MAGIC         THEN amount ELSE 0 END
# MAGIC     ) AS successful_amount
# MAGIC FROM fincore.sandbox.payments_demo;

# COMMAND ----------

