# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Project Config
# MAGIC Shared settings for the **Retail Sales Lakehouse** project. Every other notebook runs this one first with `%run ./00_config`,
# MAGIC so names and paths are defined in exactly one place.
# MAGIC
# MAGIC | Item | Value |
# MAGIC |---|---|
# MAGIC | Catalog | `workspace` (default Unity Catalog catalog in Free Edition) |
# MAGIC | Schema | `retail_lakehouse` |
# MAGIC | Landing volume | raw files arrive here (simulates a cloud storage bucket) |
# MAGIC | Checkpoint volume | Auto Loader / streaming state, which is how the pipeline knows what it already processed |

# COMMAND ----------

CATALOG = "workspace"
SCHEMA = "retail_lakehouse"
FQ = f"{CATALOG}.{SCHEMA}"                       # fully-qualified prefix for tables

LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/landing"         # raw files (CSV / JSON)
CHECKPOINTS = f"/Volumes/{CATALOG}/{SCHEMA}/checkpoints" # streaming checkpoints + inferred schemas

# Source system used to simulate an operational database
SOURCE = "samples.bakehouse"

print(f"Catalog/Schema : {FQ}")
print(f"Landing path   : {LANDING}")
print(f"Checkpoints    : {CHECKPOINTS}")
