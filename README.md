# Retail Sales Lakehouse on Databricks (Medallion Architecture)

An end-to-end **incremental ELT pipeline** built on **Databricks Free Edition** with **PySpark, Spark SQL, Delta Lake, Auto Loader and Unity Catalog**.
It ingests daily raw sales files from a bakery franchise, cleans them through **Bronze → Silver → Gold** layers, and is orchestrated as a **Databricks Job** on serverless compute.

![Databricks](https://img.shields.io/badge/Databricks-Free%20Edition-FF3621?logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-Spark%20SQL-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-ACID%20%7C%20MERGE-00ADD4)

---

## Architecture

```mermaid
flowchart TD
    A["Source: samples.bakehouse<br/>3,333 sales · 300 customers · 48 franchises<br/>~3% dirty rows injected"] --> B
    B["Landing Volume (Unity Catalog)<br/>transactions: one CSV folder per day<br/>customers / franchises: JSON"] --> C
    C["BRONZE — Auto Loader (cloudFiles, availableNow)<br/>raw strings + _ingested_at + _source_file<br/>checkpoint = each file loaded exactly once"] --> D
    D["SILVER — type, clean, mask PII, de-duplicate<br/>MERGE upsert on transaction_id<br/>bad rows → quarantine table · hard DQ asserts"] --> E
    E["GOLD — Spark SQL business tables<br/>daily franchise sales · product performance · customer value segments"] --> F["SQL queries / dashboards"]
    J{{"Databricks Job<br/>bronze → silver → gold<br/>serverless"}} -.-> C
    J -.-> D
    J -.-> E
```

## Tech stack

| Area | Used |
|---|---|
| Platform | Databricks Free Edition (serverless compute) |
| Storage / format | Delta Lake tables, Unity Catalog Volumes |
| Ingestion | Auto Loader (`cloudFiles`) with `trigger(availableNow=True)` |
| Transformation | PySpark DataFrame API, Structured Streaming `foreachBatch`, Spark SQL |
| Data quality | Rule-based validation, quarantine table, hard assertions |
| Governance | Unity Catalog (`workspace.retail_lakehouse`), PII masking |
| Orchestration | Databricks Jobs (3 dependent notebook tasks) |

## Repository layout

```
notebooks/
  00_config.py                        # shared catalog/schema/paths (used via %run)
  01_setup_and_generate_raw_data.py   # schema + volumes, lands raw CSV/JSON with injected data issues
  02_bronze_ingestion.py              # Auto Loader → bronze_* Delta tables
  03_silver_transformation.py         # cleaning, DQ, PII masking, dedupe, MERGE upsert
  04_gold_aggregates.py               # business aggregates in Spark SQL + reconciliation
  99_simulate_new_day.py              # drops the next day's file to demo incremental loads
docs/
  INTERVIEW_GUIDE.md                  # design decisions, concepts, Q&A
```

Notebooks are in Databricks **source format** (`# COMMAND ----------` cell separators). Import them via *Workspace → Import* or a Git folder.

## Tables produced (`workspace.retail_lakehouse`)

| Layer | Table | Description |
|---|---|---|
| Bronze | `bronze_transactions`, `bronze_customers`, `bronze_franchises` | Raw, append-only, all strings + ingestion metadata |
| Silver | `silver_transactions` | Typed, cleaned, de-duplicated, card number masked to last 4 |
| Silver | `silver_transactions_quarantine` | Rejected rows with `dq_reason` |
| Silver | `silver_customers`, `silver_franchises` | Latest record per key; email/phone dropped |
| Gold | `gold_daily_franchise_sales` | Revenue, orders, units, AOV per day × franchise |
| Gold | `gold_product_performance` | Revenue, share %, rank per product |
| Gold | `gold_customer_summary` | Lifetime spend + High/Medium/Low value segment (`NTILE`) |

## Key design decisions

- **Bronze keeps everything as strings** (`inferColumnTypes=false`) so a bad value never breaks ingestion; unparseable data goes to `_rescued_data`.
- **Auto Loader + checkpoints** → each file is processed exactly once; a re-run with no new files loads **0 rows**.
- **`availableNow` trigger** → streaming bookkeeping with batch cost (no always-on cluster), and works on serverless.
- **`foreachBatch` + Delta `MERGE`** on `transaction_id` → idempotent upserts; duplicates within a batch removed with `row_number()` first.
- **Quarantine instead of drop** → bad rows are kept with a reason for investigation.
- **Hard DQ assertions** (no duplicate keys, correct totals) → the Silver task fails and the Job stops before Gold refreshes on bad data.
- **`DECIMAL` for money**, `total_price` recomputed from `quantity × unit_price` (source value not trusted).
- **PII minimisation** → card number masked, customer email/phone never reach Silver.

## Results

| Metric | Initial load (May 1–14) | After Job run (+ May 15) |
|---|---|---|
| Bronze transaction rows | 2,863 | 3,056 (+193) |
| Silver transaction rows | 2,783 | 2,971 (+188) |
| Quarantined rows | 49 | 53 |
| Duplicates removed | 31 | 32 |

- Re-running Bronze with no new files: **0 new rows** (checkpoint works).
- Gold reconciliation: Silver revenue = every Gold table's revenue total (**56,169** on the initial load).
- Full Job run (Bronze → Silver → Gold) succeeded in ~1m 49s on serverless.

## How to run

1. Sign up for [Databricks Free Edition](https://www.databricks.com/learn/free-edition) and import the `notebooks/` folder.
2. Run `01_setup_and_generate_raw_data` once.
3. Run `02` → `03` → `04` (or create a Job with these three as dependent tasks).
4. Run `99_simulate_new_day`, then the Job again — only the new day's file is processed.

## Possible improvements

- Lakeflow Declarative Pipelines (DLT) with expectations instead of hand-written DQ rules
- SCD Type 2 history for customers
- Incremental Gold (MERGE affected dates) / materialized views
- CI/CD with Databricks Asset Bundles; job failure alerts
- Unity Catalog column masks and row filters

*Data: Databricks built-in `samples.bakehouse` dataset; data-quality issues were injected deliberately to exercise the cleaning layer.*
