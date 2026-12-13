# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Setup & Generate Raw Data
# MAGIC **Goal:** create the Unity Catalog objects and land *raw* files the way an upstream system would drop them.
# MAGIC
# MAGIC * Source: `samples.bakehouse` (a bakery franchise business: 3,333 sales over 17 days in May 2024, 300 customers, 48 franchises).
# MAGIC * Transactions are written as **one CSV folder per day** (`landing/transactions/date=YYYY-MM-DD/`), like daily extracts from a POS system.
# MAGIC * The first **14 days** are landed now. Notebook `99_simulate_new_day` lands the remaining days one at a time to demonstrate **incremental** loading.
# MAGIC * To make the cleaning layer meaningful, ~3% **dirty records are injected on purpose**: duplicates, missing customer IDs, negative quantities, messy product names, wrong totals.
# MAGIC * Customers and franchises (dimension data) are landed as **JSON**, which shows the pipeline handling multiple file formats.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

# MAGIC %md ## 1. Create schema and volumes (Unity Catalog)

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {FQ} COMMENT 'Retail sales lakehouse - medallion architecture demo'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {FQ}.landing COMMENT 'Raw files landed by source systems'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {FQ}.checkpoints COMMENT 'Streaming checkpoints and Auto Loader schemas'")
display(spark.sql(f"SHOW VOLUMES IN {FQ}"))

# COMMAND ----------

# MAGIC %md ## 2. Land dimension data as JSON

# COMMAND ----------

(spark.table(f"{SOURCE}.sales_customers")
      .write.mode("overwrite").json(f"{LANDING}/customers/batch=initial"))

(spark.table(f"{SOURCE}.sales_franchises")
      .write.mode("overwrite").json(f"{LANDING}/franchises/batch=initial"))

print("Customers and franchises landed as JSON")

# COMMAND ----------

# MAGIC %md ## 3. Build the transaction feed with deliberate data-quality problems

# COMMAND ----------

from pyspark.sql import functions as F

tx = (spark.table(f"{SOURCE}.sales_transactions")
           .withColumn("txn_date", F.to_date("dateTime")))

# Deterministic "random" selection so every run produces the same dirty rows
h = F.abs(F.hash("transactionID")) % 1000

dirty = (tx
    # 1) missing customer id  (~1%)
    .withColumn("customerID", F.when(h < 10, F.lit(None)).otherwise(F.col("customerID")))
    # 2) negative quantity    (~0.5%)
    .withColumn("quantity", F.when((h >= 10) & (h < 15), -F.col("quantity")).otherwise(F.col("quantity")))
    # 3) messy product names: extra spaces / upper case (~5%)
    .withColumn("product", F.when((h >= 15) & (h < 65), F.concat(F.lit("  "), F.upper("product"), F.lit(" ")))
                            .otherwise(F.col("product")))
    # 4) wrong totalPrice (~0.5%) -> silver recomputes it
    .withColumn("totalPrice", F.when((h >= 65) & (h < 70), F.col("totalPrice") + 999).otherwise(F.col("totalPrice")))
)

# 5) exact duplicates (~1%): the same transaction sent twice by the source
dupes = dirty.where(h >= 990)
feed = dirty.unionByName(dupes)

print(f"Clean source rows: {tx.count()}  |  Feed rows incl. duplicates: {feed.count()}")

# COMMAND ----------

# MAGIC %md ## 4. Land the first 14 days, one folder per day

# COMMAND ----------

dates = sorted([r.txn_date for r in feed.select("txn_date").distinct().collect()])
initial_dates, future_dates = dates[:14], dates[14:]

# Keep the not-yet-landed days in a staging table so 99_simulate_new_day can drop them later
(feed.where(F.col("txn_date").isin(future_dates))
     .write.mode("overwrite").saveAsTable(f"{FQ}._staging_future_transactions"))

for d in initial_dates:
    (feed.where(F.col("txn_date") == d).drop("txn_date")
         .coalesce(1)
         .write.mode("overwrite").option("header", True)
         .csv(f"{LANDING}/transactions/date={d}"))

print(f"Landed {len(initial_dates)} days: {initial_dates[0]} -> {initial_dates[-1]}")
print(f"Held back for incremental demo: {future_dates}")

# COMMAND ----------

display(dbutils.fs.ls(f"{LANDING}/transactions"))
