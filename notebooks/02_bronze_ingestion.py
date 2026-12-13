# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze: Raw Ingestion with Auto Loader
# MAGIC **Bronze = a raw, append-only copy of the source, plus ingestion metadata.** No business logic here.
# MAGIC
# MAGIC Why **Auto Loader** (`cloudFiles`)?
# MAGIC * It **only reads new files**. The file names it has already processed are kept in the *checkpoint*, so re-running never duplicates data.
# MAGIC * **Schema inference and evolution**: the schema is stored in `schemaLocation`. Unexpected columns or bad values go to `_rescued_data` and are not lost.
# MAGIC * `trigger(availableNow=True)` processes everything new and then **stops**, which gives incremental batch behaviour and works on Free Edition serverless compute.
# MAGIC
# MAGIC All bronze columns are kept as **strings** (`inferColumnTypes = false`), so a bad value can never break ingestion. Typing happens in Silver.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql import functions as F

def ingest_to_bronze(entity: str, file_format: str):
    """Incrementally load new files from landing/<entity> into bronze_<entity>."""
    target = f"{FQ}.bronze_{entity}"
    before = spark.table(target).count() if spark.catalog.tableExists(target) else 0

    reader = (spark.readStream.format("cloudFiles")
              .option("cloudFiles.format", file_format)
              .option("cloudFiles.schemaLocation", f"{CHECKPOINTS}/bronze_{entity}/_schema")
              .option("cloudFiles.inferColumnTypes", "false"))
    if file_format == "csv":
        reader = reader.option("header", "true")

    query = (reader.load(f"{LANDING}/{entity}")
             .withColumn("_ingested_at", F.current_timestamp())          # when we loaded it
             .withColumn("_source_file", F.col("_metadata.file_path"))   # lineage: which file it came from
             .writeStream
             .option("checkpointLocation", f"{CHECKPOINTS}/bronze_{entity}/_checkpoint")
             .option("mergeSchema", "true")
             .trigger(availableNow=True)
             .toTable(target))
    query.awaitTermination()
    print(f"{target:<45} new rows this run: {spark.table(target).count() - before}")

# COMMAND ----------

ingest_to_bronze("transactions", "csv")
ingest_to_bronze("customers",    "json")
ingest_to_bronze("franchises",   "json")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Rows per source file: proves every daily file was picked up exactly once
# MAGIC SELECT regexp_extract(_source_file, 'date=([0-9-]+)', 1) AS landed_day,
# MAGIC        count(*)                                          AS rows,
# MAGIC        max(_ingested_at)                                 AS ingested_at
# MAGIC FROM workspace.retail_lakehouse.bronze_transactions
# MAGIC GROUP BY 1 ORDER BY 1
