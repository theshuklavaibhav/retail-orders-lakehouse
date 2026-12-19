# Databricks notebook source
# MAGIC %md
# MAGIC # Retail Orders Lakehouse — Silver Layer
# MAGIC
# MAGIC ## Objective
# MAGIC Transform raw Bronze data into cleaned, validated
# MAGIC and business-ready Delta datasets.
# MAGIC
# MAGIC ## Source
# MAGIC - Bronze customers
# MAGIC - Bronze products
# MAGIC - Bronze orders
# MAGIC
# MAGIC ## Transformations
# MAGIC - Latest snapshot extraction
# MAGIC - Data standardization
# MAGIC - Deduplication using window functions
# MAGIC - Referential integrity validation
# MAGIC - Invalid record quarantine
# MAGIC
# MAGIC ## Destination
# MAGIC - Silver customers
# MAGIC - Silver products
# MAGIC - Silver orders
# MAGIC - Silver quarantine_orders
# MAGIC
# MAGIC ## Orchestration
# MAGIC Azure Data Factory

# COMMAND ----------

# MAGIC %md
# MAGIC ## Imports and Configuration

# COMMAND ----------

# Imports
import json

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Pipeline parameters
dbutils.widgets.text("run_date", "")
run_date = dbutils.widgets.get("run_date")

# Storage configuration
account = "stretailproject"

bronze = f"abfss://bronze@{account}.dfs.core.windows.net/retail"

silver = f"abfss://silver@{account}.dfs.core.windows.net/retail"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reusable functions

# COMMAND ----------

def latest_snapshot(path):
    """
    Read the latest available ingestion date
    from a Bronze dataset.
    """

    df = spark.read.parquet(path)

    latest_date = (
        df.agg(F.max("ingest_date"))
        .first()[0]
    )

    return (
        df.filter(F.col("ingest_date") == latest_date)
        .drop("ingest_date")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC # Read Bronze Data

# COMMAND ----------

raw_customers = latest_snapshot(bronze + "/customers")

raw_products = latest_snapshot(bronze + "/products")

raw_orders = spark.read.parquet(bronze + "/orders")

# COMMAND ----------

# MAGIC %md
# MAGIC # Temporary failure simulation for ADF testing

# COMMAND ----------

# raise RuntimeError("TEST_FAILURE: Simulated Silver transformation failure")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clean customer and product data

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql import functions as F

# Customer deduplication window
customer_window = (
    Window.partitionBy("customer_id")
    .orderBy(F.col("modified_date").desc_nulls_last())
)

# Customer cleaning
cust = (
    raw_customers
    .withColumn("name", F.initcap(F.trim("name")))
    .withColumn("city", F.initcap(F.trim("city")))
    .withColumn("rn", F.row_number().over(customer_window))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

# Product cleaning (unchanged)
prod = (
    raw_products
    .dropDuplicates(["product_id"])
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verify the transformation

# COMMAND ----------

display(cust.filter(F.col("customer_id") == 1))

print("Total customers:", cust.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Deduplicate orders

# COMMAND ----------

# Retain the latest version of each order
window_spec = (
    Window.partitionBy("order_id")
    .orderBy(F.col("modified_date").desc())
)

orders = (
    raw_orders
    .withColumn("rn", F.row_number().over(window_spec))
    .filter(F.col("rn") == 1)
    .drop("rn", "ingest_date")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate orders

# COMMAND ----------

# Validate customer, product and quantity
valid = (
    orders
    .join(
        cust.select("customer_id"),
        "customer_id",
        "left_semi"
    )
    .join(
        prod.select("product_id"),
        "product_id",
        "left_semi"
    )
    .filter(F.col("quantity") > 0)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Quarantine invalid orders

# COMMAND ----------

bad = (
    orders
    .join(
        valid.select("order_id"),
        "order_id",
        "left_anti"
    )
    .withColumn(
        "reason",
        F.lit(
            "Unknown customer, unknown product "
            "or non-positive quantity"
        )
    )
    .withColumn(
        "quarantined_at",
        F.current_timestamp()
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pre-write validation

# COMMAND ----------

# Calculate record counts
total_orders = orders.count()
valid_count = valid.count()
bad_count = bad.count()

# Validate record reconciliation
assert total_orders == valid_count + bad_count, (
    "Order reconciliation failed"
)

print(f"Total orders   : {total_orders}")
print(f"Valid orders   : {valid_count}")
print(f"Invalid orders : {bad_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write Silver datasets

# COMMAND ----------

silver_tables = {
    "customers": cust,
    "products": prod,
    "orders": valid,
    "quarantine_orders": bad
}

for table_name, df in silver_tables.items():

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .save(f"{silver}/{table_name}")
    )

    print(f"Successfully written: {table_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verify persisted Silver data

# COMMAND ----------

silver_customers = spark.read.format("delta").load(f"{silver}/customers")

display(
    silver_customers.filter(F.col("customer_id") == 1)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Post-write verification

# COMMAND ----------

for table_name in silver_tables:

    df = (
        spark.read
        .format("delta")
        .load(f"{silver}/{table_name}")
    )

    print(f"{table_name}: {df.count()} records")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Return output to ADF

# COMMAND ----------

result = {
    "status": "Succeeded",
    "rows_valid": valid_count,
    "rows_bad": bad_count
}

print(json.dumps(result))

dbutils.notebook.exit(json.dumps(result))