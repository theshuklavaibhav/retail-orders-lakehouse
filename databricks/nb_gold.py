# Databricks notebook source
# MAGIC %md
# MAGIC # Required Libraries

# COMMAND ----------

import json
from pyspark.sql import functions as F
from delta.tables import DeltaTable

# COMMAND ----------

# MAGIC %md
# MAGIC ### Notebook Parameters

# COMMAND ----------

dbutils.widgets.text("run_date","")
run_date = dbutils.widgets.get("run_date")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Storage Paths:

# COMMAND ----------

account = 'stretailproject'

silver = f"abfss://silver@{account}.dfs.core.windows.net/retail"

gold = f"abfss://gold@{account}.dfs.core.windows.net/retail"

# COMMAND ----------

# MAGIC %md
# MAGIC # Read Silver Datasets

# COMMAND ----------

cust = spark.read.format('delta').load(
    silver + '/customers'
)

cust.display()

prod = spark.read.format('delta').load(
    silver + '/products'
)

prod.display()

orders = spark.read.format('delta').load(
    silver + '/orders'
)

orders.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Implement SCD Type 1: Product dimension

# COMMAND ----------

product_path = gold + "/dim_products"

if DeltaTable.isDeltaTable(spark,product_path):
    target = DeltaTable.forPath(spark,product_path)

    (
        target.alias('t')
        .merge(
            prod.alias("s"),
            't.product_id = s.product_id'
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

else:
    prod.write.format('delta').mode('error').save(product_path)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verify Product Dimension

# COMMAND ----------

dim_product = spark.read.format('delta').load(
    product_path
)

display(dim_product)

print("Product Dimension count : ", dim_product.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD Type 2: Customer Dimension

# COMMAND ----------

# MAGIC %md
# MAGIC ### Customer Source

# COMMAND ----------

customer_path = gold + "/dim_customer"
print(customer_path)
cs = cust.select(
    "customer_id",
    "name",
    "city"
)

display(cs)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Implement SCD Type 2 using Delta MERGE

# COMMAND ----------

# Initial Load
if not DeltaTable.isDeltaTable(spark,customer_path):
    (
        cs
        .withColumn("start_date",F.current_date())
        .withColumn("end_date",F.lit(None).cast('date'))
        .withColumn("is_current",F.lit(True))
        .write
        .format('delta')
        .mode('error')
        .save(customer_path)
    )

else:

    target = DeltaTable.forPath(spark,customer_path)

    # Get active customer customer records
    current = target.toDF().filter(
        F.col('is_current') == True
    )

    # Identify changed customers

    changed = (
        cs.alias('s')
        .join(
            current.alias('t'),
            'customer_id',
            'inner'
        )
        .filter(
            (~F.col('s.name').eqNullSafe(F.col('t.name'))) |
            (~F.col('s.city').eqNullSafe(F.col('t.city')))
        )
        .select('s.*')
    )

    # Prepare records for Merge

    staged = (
        cs.withColumn(
            'merge_key',F.col('customer_id')
        )
        .unionByName(
            changed.withColumn(
                'merge_key',F.lit(None).cast('int')
            )
        )
    )

    #Performing SCD Type 2 MERGE

    (
        target.alias('t')
        .merge(
            staged.alias('s'),
            '''
            t.customer_id = s.merge_key
            AND t.is_current = true
            '''
        )
        .whenMatchedUpdate(
            condition = '''
                NOT(s.name <=> t.name)
                OR NOT (s.city <=> t.city)
            ''',

            set = {
                'end_date' : 'current_date()',
                'is_current' : 'false'
            }
        )
        .whenNotMatchedInsert(
            values={
                'customer_id' : 's.customer_id',
                'name' : 's.name',
                'city': 's.city',
                'start_date' : 'current_date()',
                'end_date': 'CAST(NULL AS DATE)',
                'is_current': 'true'
            }
        )
        .execute()
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verify Customer dimension

# COMMAND ----------


dim_customer = spark.read.format('delta').load(customer_path)

dim_customer.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Making fact table 

# COMMAND ----------

# MAGIC %md
# MAGIC ### Preparing fact dataframe

# COMMAND ----------

fact_path = gold + '/fact_orders'

fact = (
    orders
    .join(
        prod.select('product_id','price'),
        'product_id',
        'inner'
    )
    .withColumn(
        'amount',
        F.col('quantity') * F.col('price')
    )
    .select(
        'order_id',
        'customer_id',
        'product_id',
        'quantity',
        'amount',
        'order_date',
        'modified_date'
    )
)

fact.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Implement Delta Merge

# COMMAND ----------

if not DeltaTable.isDeltaTable(spark,fact_path):
    (
        fact.write
        .format('delta')
        .mode('error')
        .save(fact_path)
    )
else :
    # Incremental Load
    target = DeltaTable.forPath(spark,fact_path)
    (
        target.alias('t')
        .merge(
            fact.alias('s'),
            "t.order_id = s.order_id"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

# COMMAND ----------

fact_orders = spark.read.format('delta').load(fact_path)

display(fact_orders)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate total revenue

# COMMAND ----------

display(
    fact_orders.agg(
        F.count('order_id').alias("Total_Orders"),
        F.sum('quantity').alias('Total_Item_Sold'),
        F.sum('amount').alias('Total_Revenue')
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC # Daily Sales By City

# COMMAND ----------

# MAGIC %md
# MAGIC ### Joining fact_orders and dims_customer

# COMMAND ----------

current_customers = (
    dim_customer
    .filter('is_current == True').
    select('customer_id',F.col("city"))
)

display(current_customers.orderBy('customer_id'))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Preventive data quality check

# COMMAND ----------

assert (
    current_customers.count()
    == current_customers.select("customer_id").distinct().count()
), "Duplicate current customer records detected"

# COMMAND ----------

# Select only current customer records
current_customers = (
    dim_customer
    .filter(F.col("is_current") == True)
    .select("customer_id", "city")
)

daily_sales = (
    fact_orders
    .join(
        current_customers,
        'customer_id',
        'inner'
    )
    .groupBy(F.col('order_date'),F.col('city'))
    .agg(
        F.sum('amount').alias('Daily_Revenue'),
        F.count('order_id').alias('Total_Daily_Orders'),
        F.sum('quantity').alias('Total_Item_Sold')
    )
)

display(daily_sales
        .agg(
            F.sum('Daily_Revenue'),
            F.sum('Total_Daily_Orders'),
            F.sum('Total_Item_Sold')
        )
    )

display(daily_sales.orderBy('order_date','city'))

# COMMAND ----------

# MAGIC %md
# MAGIC # Gold Layer Validation and Notebook Output

# COMMAND ----------

sales_path = gold + '/daily_sales_by_city'

(
    daily_sales
    .write
    .format('delta')
    .mode('overwrite')
    .save(sales_path)
)

# COMMAND ----------

for table in [
    "dim_customer",
    "dim_products",
    "fact_orders",
    "daily_sales_by_city"
]:
    df = spark.read.format("delta").load(gold + "/" + table)
    print(f"{table}: {df.count()} records")

# COMMAND ----------

# MAGIC %md
# MAGIC # Data Quality Validation

# COMMAND ----------

sales = spark.read.format("delta").load(sales_path)

fact_revenue = fact_orders.agg(F.sum("amount")).first()[0]

sales_revenue = sales.agg(F.sum("Daily_Revenue")).first()[0]

sales_orders = sales.agg(F.sum("Total_Daily_Orders")).first()[0]

assert fact_revenue == sales_revenue, "Revenue mismatch"

assert fact_orders.count() == sales_orders, "Order count mismatch"

print("Gold layer validation successful")

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

#Return NoteBook Output 

result = {
    'status': 'succeeded',
    'fact_rows': fact_orders.count(),
    'sales_rows': sales.count(),
    'total_revenue': float(fact_revenue)
}

print(json.dumps(result))

dbutils.notebook.exit(json.dumps(result))