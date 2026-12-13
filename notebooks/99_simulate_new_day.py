# Databricks notebook source
# MAGIC %md
# MAGIC # 99 · Simulate a New Day of Data
# MAGIC Lands the **next held-back day** of transactions into the landing volume, as if the POS system had just dropped a new daily file.
# MAGIC Run this, then run the job (or notebooks 02 → 04): bronze picks up **only the new file**, silver merges only the new rows, and gold is refreshed.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql import functions as F

staging = spark.table(f"{FQ}._staging_future_transactions")
landed = {f.name.rstrip("/").split("=")[1] for f in dbutils.fs.ls(f"{LANDING}/transactions") if f.name.startswith("date=")}
pending = sorted(str(r.txn_date) for r in staging.select("txn_date").distinct().collect() if str(r.txn_date) not in landed)

if not pending:
    print("All days have been landed. Nothing left to simulate.")
else:
    d = pending[0]
    (staging.where(F.col("txn_date") == d).drop("txn_date")
            .coalesce(1).write.mode("overwrite").option("header", True)
            .csv(f"{LANDING}/transactions/date={d}"))
    print(f"Landed new day {d}. Days still pending: {pending[1:]}")
