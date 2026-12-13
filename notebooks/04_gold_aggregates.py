# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold: Business-Ready Aggregates
# MAGIC **Gold = tables shaped for one business question each**, joined and aggregated, ready for BI and dashboards.
# MAGIC Written in **Spark SQL** (`CREATE OR REPLACE TABLE ... AS SELECT`). The data is small, so a full rebuild is simple and always consistent with silver.
# MAGIC
# MAGIC | Table | Grain | Answers |
# MAGIC |---|---|---|
# MAGIC | `gold_daily_franchise_sales` | day × franchise | How much did each store sell each day? |
# MAGIC | `gold_product_performance` | product | Which products drive revenue? |
# MAGIC | `gold_customer_summary` | customer | Who are our most valuable customers? |

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG workspace;
# MAGIC USE SCHEMA retail_lakehouse;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold_daily_franchise_sales
# MAGIC COMMENT 'Daily revenue, orders and units per franchise'
# MAGIC AS
# MAGIC SELECT t.transaction_date,
# MAGIC        t.franchise_id,
# MAGIC        f.franchise_name,
# MAGIC        f.city,
# MAGIC        f.country,
# MAGIC        COUNT(*)                     AS orders,
# MAGIC        SUM(t.quantity)              AS units_sold,
# MAGIC        SUM(t.total_price)           AS revenue,
# MAGIC        ROUND(AVG(t.total_price), 2) AS avg_order_value
# MAGIC FROM silver_transactions t
# MAGIC LEFT JOIN silver_franchises f ON t.franchise_id = f.franchise_id
# MAGIC GROUP BY ALL;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold_product_performance
# MAGIC COMMENT 'Revenue and volume per product with revenue rank and share'
# MAGIC AS
# MAGIC SELECT product,
# MAGIC        COUNT(*)                                                  AS orders,
# MAGIC        SUM(quantity)                                             AS units_sold,
# MAGIC        SUM(total_price)                                          AS revenue,
# MAGIC        ROUND(100 * SUM(total_price) / SUM(SUM(total_price)) OVER (), 2) AS revenue_share_pct,
# MAGIC        RANK() OVER (ORDER BY SUM(total_price) DESC)              AS revenue_rank
# MAGIC FROM silver_transactions
# MAGIC GROUP BY product;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold_customer_summary
# MAGIC COMMENT 'Lifetime value per customer with a simple value segment'
# MAGIC AS
# MAGIC WITH c AS (
# MAGIC   SELECT customer_id,
# MAGIC          COUNT(*)              AS orders,
# MAGIC          SUM(total_price)      AS lifetime_spend,
# MAGIC          MIN(transaction_date) AS first_purchase,
# MAGIC          MAX(transaction_date) AS last_purchase
# MAGIC   FROM silver_transactions
# MAGIC   GROUP BY customer_id
# MAGIC )
# MAGIC SELECT c.*,
# MAGIC        cu.first_name, cu.last_name, cu.country,
# MAGIC        CASE NTILE(3) OVER (ORDER BY c.lifetime_spend DESC)
# MAGIC             WHEN 1 THEN 'High' WHEN 2 THEN 'Medium' ELSE 'Low' END AS value_segment
# MAGIC FROM c
# MAGIC LEFT JOIN silver_customers cu ON c.customer_id = cu.customer_id;

# COMMAND ----------

# MAGIC %md ## Validation: gold must reconcile with silver

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT (SELECT SUM(total_price) FROM silver_transactions)     AS silver_revenue,
# MAGIC        (SELECT SUM(revenue) FROM gold_daily_franchise_sales)  AS gold_daily_revenue,
# MAGIC        (SELECT SUM(revenue) FROM gold_product_performance)    AS gold_product_revenue,
# MAGIC        (SELECT SUM(lifetime_spend) FROM gold_customer_summary) AS gold_customer_revenue

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM gold_product_performance ORDER BY revenue_rank LIMIT 10
