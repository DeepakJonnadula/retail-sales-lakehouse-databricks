# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver: Clean, Validate, De-duplicate, Upsert
# MAGIC **Silver = trusted, typed, de-duplicated data at the original grain (one row per transaction).**
# MAGIC
# MAGIC What happens here:
# MAGIC 1. **Type casting** of the bronze string columns to proper types.
# MAGIC 2. **Standardisation**: trim and title-case product names, lower-case payment methods.
# MAGIC 3. **Data-quality rules**. Rows that fail go to a **quarantine table** with the reason, so nothing is silently dropped.
# MAGIC 4. **Recompute `total_price`** from quantity × unit price (the source value is not trusted).
# MAGIC 5. **PII handling**: the card number is **masked** to its last 4 digits.
# MAGIC 6. **De-duplication** within each batch, then **`MERGE` (upsert)** into the silver table on `transaction_id`, which makes re-runs **idempotent**.
# MAGIC
# MAGIC Silver reads bronze as a **stream with `foreachBatch`**, so each run only processes bronze rows it has not seen before.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {FQ}.silver_transactions (
  transaction_id   BIGINT    COMMENT 'Business key',
  customer_id      BIGINT,
  franchise_id     BIGINT,
  transaction_ts   TIMESTAMP,
  transaction_date DATE,
  product          STRING,
  quantity         INT,
  unit_price       DECIMAL(10,2),
  total_price      DECIMAL(12,2) COMMENT 'Recomputed = quantity * unit_price',
  payment_method   STRING,
  card_last4       STRING    COMMENT 'PII masked - full card number never stored in silver',
  _ingested_at     TIMESTAMP,
  _updated_at      TIMESTAMP
) COMMENT 'Cleaned, de-duplicated sales transactions'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {FQ}.silver_transactions_quarantine (
  transaction_id STRING, customer_id STRING, franchise_id STRING, product STRING,
  quantity STRING, unit_price STRING, dq_reason STRING, _source_file STRING, _quarantined_at TIMESTAMP
) COMMENT 'Rows rejected by data-quality rules, kept for investigation'
""")

# COMMAND ----------

# MAGIC %md ## Transactions: cleaning logic

# COMMAND ----------

def clean(df):
    return (df.select(
        F.col("transactionID").cast("bigint").alias("transaction_id"),
        F.col("customerID").cast("bigint").alias("customer_id"),
        F.col("franchiseID").cast("bigint").alias("franchise_id"),
        F.to_timestamp("dateTime").alias("transaction_ts"),
        F.initcap(F.trim("product")).alias("product"),
        F.col("quantity").cast("int").alias("quantity"),
        F.col("unitPrice").cast("decimal(10,2)").alias("unit_price"),
        F.lower(F.trim("paymentMethod")).alias("payment_method"),
        F.substring(F.col("cardNumber").cast("string"), -4, 4).alias("card_last4"),
        "_ingested_at", "_source_file",
        # keep raw values for the quarantine table
        F.col("transactionID").alias("raw_transaction_id"), F.col("customerID").alias("raw_customer_id"),
        F.col("franchiseID").alias("raw_franchise_id"), F.col("product").alias("raw_product"),
        F.col("quantity").alias("raw_quantity"), F.col("unitPrice").alias("raw_unit_price"))
      .withColumn("transaction_date", F.to_date("transaction_ts"))
      .withColumn("total_price", (F.col("quantity") * F.col("unit_price")).cast("decimal(12,2)"))
      # Data-quality rules: first failing rule wins
      .withColumn("dq_reason",
          F.when(F.col("transaction_id").isNull(), "missing transaction_id")
           .when(F.col("customer_id").isNull(),    "missing customer_id")
           .when(F.col("franchise_id").isNull(),   "missing franchise_id")
           .when(F.col("transaction_ts").isNull(), "invalid timestamp")
           .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "non-positive quantity")
           .when(F.col("unit_price").isNull() | (F.col("unit_price") <= 0), "non-positive unit_price")))

def upsert_transactions(batch_df, batch_id):
    cleaned = clean(batch_df)

    # 1) Quarantine bad rows
    (cleaned.where("dq_reason IS NOT NULL")
        .select(F.col("raw_transaction_id").alias("transaction_id"), F.col("raw_customer_id").alias("customer_id"),
                F.col("raw_franchise_id").alias("franchise_id"), F.col("raw_product").alias("product"),
                F.col("raw_quantity").alias("quantity"), F.col("raw_unit_price").alias("unit_price"),
                "dq_reason", "_source_file", F.current_timestamp().alias("_quarantined_at"))
        .write.mode("append").saveAsTable(f"{FQ}.silver_transactions_quarantine"))

    # 2) Good rows: keep only the latest copy of each transaction within the batch
    w = Window.partitionBy("transaction_id").orderBy(F.col("_ingested_at").desc())
    good = (cleaned.where("dq_reason IS NULL")
            .withColumn("rn", F.row_number().over(w)).where("rn = 1")
            .select("transaction_id", "customer_id", "franchise_id", "transaction_ts", "transaction_date",
                    "product", "quantity", "unit_price", "total_price", "payment_method", "card_last4",
                    "_ingested_at", F.current_timestamp().alias("_updated_at")))

    # 3) MERGE = idempotent upsert on the business key
    (DeltaTable.forName(spark, f"{FQ}.silver_transactions").alias("t")
        .merge(good.alias("s"), "t.transaction_id = s.transaction_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())

# COMMAND ----------

q = (spark.readStream.table(f"{FQ}.bronze_transactions")
     .writeStream
     .foreachBatch(upsert_transactions)
     .option("checkpointLocation", f"{CHECKPOINTS}/silver_transactions/_checkpoint")
     .trigger(availableNow=True)
     .start())
q.awaitTermination()
print("silver_transactions updated")

# COMMAND ----------

# MAGIC %md ## Dimensions: customers and franchises
# MAGIC Small reference tables are rebuilt from bronze on every run (latest record per key wins).
# MAGIC The customer email and phone are not copied to silver (data minimisation).

# COMMAND ----------

def latest(df, key):
    w = Window.partitionBy(key).orderBy(F.col("_ingested_at").desc())
    return df.withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn")

customers = (latest(spark.table(f"{FQ}.bronze_customers"), "customerID")
    .select(F.col("customerID").cast("bigint").alias("customer_id"),
            F.initcap(F.trim("first_name")).alias("first_name"),
            F.initcap(F.trim("last_name")).alias("last_name"),
            F.trim("city").alias("city"), F.trim("state").alias("state"),
            F.trim("country").alias("country"), F.trim("continent").alias("continent"),
            F.trim("gender").alias("gender"))
    .where("customer_id IS NOT NULL"))
customers.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{FQ}.silver_customers")

franchises = (latest(spark.table(f"{FQ}.bronze_franchises"), "franchiseID")
    .select(F.col("franchiseID").cast("bigint").alias("franchise_id"),
            F.trim("name").alias("franchise_name"), F.trim("city").alias("city"),
            F.trim("country").alias("country"), F.trim("size").alias("size"),
            F.col("latitude").cast("double").alias("latitude"),
            F.col("longitude").cast("double").alias("longitude"))
    .where("franchise_id IS NOT NULL"))
franchises.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{FQ}.silver_franchises")

# COMMAND ----------

# MAGIC %md ## Data-quality report

# COMMAND ----------

bronze_n = spark.table(f"{FQ}.bronze_transactions").count()
silver_n = spark.table(f"{FQ}.silver_transactions").count()
quarantine = spark.table(f"{FQ}.silver_transactions_quarantine")
print(f"Bronze rows: {bronze_n} | Silver rows: {silver_n} | Quarantined: {quarantine.count()} | "
      f"Duplicates removed: {bronze_n - silver_n - quarantine.count()}")

# Hard checks: fail the job if silver is not trustworthy
dupe_keys = spark.sql(f"SELECT count(*) - count(DISTINCT transaction_id) AS d FROM {FQ}.silver_transactions").first().d
bad_totals = spark.sql(f"SELECT count(*) AS c FROM {FQ}.silver_transactions WHERE total_price <> quantity * unit_price").first().c
assert dupe_keys == 0, f"{dupe_keys} duplicate transaction_ids in silver"
assert bad_totals == 0, f"{bad_totals} rows with wrong total_price"
print("All silver data-quality checks passed")

display(quarantine.groupBy("dq_reason").count().orderBy(F.desc("count")))
