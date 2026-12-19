# 06 --- Databricks Transformations

Retail Orders Lakehouse \| Technical implementation \| Baseline: 19 December 2026

## 1. Purpose and architecture

Azure Databricks transforms Bronze Parquet data into validated Silver Delta datasets and analytical Gold Delta datasets. Azure Data Factory (ADF) orchestrates ingestion, Silver processing, validation and Gold processing in sequence.

``` text
Bronze Parquet → nb-silver → Silver Delta → nb-gold → Gold Delta
                              └── quarantine_orders
```

See [architecture](02_architecture.md), [data model](03_data_model.md) and [ADF pipelines](05_adf_pipelines.md).

## 2. Implementation inventory

  ---------------------------------------------------------------------------------------------------------
  Component                           Repository source
  ----------------------------------- ---------------------------------------------------------------------
  Silver notebook                     [nb_silver.py](../databricks/nb_silver.py)

  Gold notebook                       [nb_gold.py](../databricks/nb_gold.py)

  Silver job                          [job-retail-silver.json](../databricks/jobs/job-retail-silver.json)

  Gold job                            [job-retail-gold.json](../databricks/jobs/job-retail-gold.json)
  ---------------------------------------------------------------------------------------------------------

Both notebooks use PySpark and Databricks notebook utilities. Gold also uses `delta.tables.DeltaTable`. Storage paths follow `abfss://<layer>@<storage-account>.dfs.core.windows.net/retail`. The exported notebooks hardcode the project storage account; the `run_date` widget is read but does not control data selection.

## 3. Silver processing

### 3.1 Read and standardize

`latest_snapshot(path)` reads Bronze Parquet, finds the maximum `ingest_date`, selects that partition and drops the partition column. Customers and products use this function; orders read all available partitions under the canonical orders path. Stores are ingested by ADF but not consumed by these notebooks.

Customer names and cities are trimmed and converted to title case. A window partitioned by `customer_id`, ordered by descending `modified_date` with nulls last, retains row number 1. Products use `dropDuplicates(["product_id"])`. Orders use a window partitioned by `order_id`, ordered by descending `modified_date`, retaining the latest row and dropping `rn` and `ingest_date`.

### 3.2 Validate and quarantine

Valid orders must match a customer and product in the cleaned dimensions and have positive quantity. Left-semi joins enforce membership without adding dimension columns. A left-anti join on `order_id` separates invalid orders from the deduplicated input. Quarantine adds a generic `reason` and `quarantined_at` timestamp.

``` python
assert total_orders == valid_count + bad_count, (
    "Order reconciliation failed"
)
```

The assertion reconciles the deduplicated input, not the raw Bronze row count. It does not independently establish every possible business constraint.

### 3.3 Persist and verify

  Silver path suffix   Write strategy      Baseline rows
  -------------------- ----------------- ---------------
  customers            Delta overwrite                 5
  products             Delta overwrite                 5
  orders               Delta overwrite                10
  quarantine_orders    Delta overwrite                 2

The notebook rereads persisted customers and prints counts for all four outputs. Post-write counts are informational rather than asserted. The baseline has 12 distinct orders, 10 valid and 2 invalid (83.33% valid). Order 9 has unknown customer 99 and quantity 0; order 12 has quantity -3. Quarantine reasons are not rule-specific.

### 3.4 Output contract

``` json
{"status":"Succeeded","rows_valid":10,"rows_bad":2}
```

The notebook serializes the result with `json.dumps` and returns it using `dbutils.notebook.exit`. A commented failure simulation is retained for controlled ADF testing; it is not active in the exported source.

## 4. Gold processing

Gold reads persisted Silver customers, products and valid orders.

### 4.1 Product dimension --- SCD Type 1

Target: `gold/dim_products`. On first load, create a Delta dataset using error mode. Otherwise merge on `product_id` with `whenMatchedUpdateAll()` and `whenNotMatchedInsertAll()`. This maintains the latest product attributes without historical versions.

Baseline: product 101 changed from Milk 1L to Fresh Milk 1L, price 60, with five product records retained. The current-state screenshot supports the final value; historical overwrite evidence also depends on the previously reported change test.

### 4.2 Customer dimension --- SCD Type 2

Target: `gold/dim_customer`. Source attributes are `customer_id`, `name` and `city`. Initial records receive `start_date = current_date()`, null `end_date` and a current flag. The initial source uses `F.lit('True')` (a string), while subsequent filters and MERGE expressions use Boolean values; the actual persisted type must be checked before any migration.

For subsequent loads:

1.  Select current target versions.
2.  Detect name or city changes with null-safe comparisons.
3.  Stage all source rows with their customer ID as merge key; append changed rows with a null merge key.
4.  Match current records by customer ID. Expire changed matches with the processing date and false current flag.
5.  Insert unmatched rows as new current versions with null end date.

  Customer     City      Start date   End date     Current
  ------------ --------- ------------ ------------ ---------
  1 --- Asha   Delhi     2026-12-11   2026-12-19   False
  1 --- Asha   Gurgaon   2026-12-19   NULL         True

Baseline: six versions, five current customers, one historical version. Dates are processing dates, not source-effective timestamps. No surrogate key is implemented.

### 4.3 Fact orders

Target: `gold/fact_orders`. Join valid Silver orders to Silver product prices by `product_id`; calculate `amount = quantity * price`. Select `order_id`, `customer_id`, `product_id`, `quantity`, `amount`, `order_date`, `modified_date`. Initial creation uses error mode; subsequent Delta MERGE matches `order_id`, updating matched rows and inserting unmatched rows. The input is the full valid Silver dataset, not only newly ingested orders.

### 4.4 Daily sales by city

Target: `gold/daily_sales_by_city`. Filter the customer dimension to current versions and assert that current customer count equals distinct customer ID count. Join persisted fact orders to current customers and group by `order_date` and `city`.

  Output metric        Expression
  -------------------- -----------------
  Daily_Revenue        sum(amount)
  Total_Daily_Orders   count(order_id)
  Total_Item_Sold      sum(quantity)

Write the aggregate in Delta overwrite mode. Joining the full SCD2 dimension would duplicate orders for customers with multiple versions. The current-only join prevents that fanout but assigns historical orders to the customer's current city.

### 4.5 Reconciliation and output

The notebook rereads persisted daily sales, compares summed revenue with fact revenue and compares summed daily order counts with fact row count. Both assertions must pass before the success output. These checks occur after writes; they do not roll back earlier commits on failure.

  Baseline metric             Value
  ------------------------- -------
  Product dimension rows          5
  Customer dimension rows         6
  Fact rows                      10
  Daily sales rows               10
  Items sold                     25
  Total revenue                2386

``` json
{"status":"succeeded","fact_rows":10,"sales_rows":10,"total_revenue":2386.0}
```

Gold uses lowercase `succeeded`, unlike Silver. ADF should not assume identical status casing.

## 5. Job orchestration and security

  Setting               Silver                  Gold
  --------------------- ----------------------- -----------------------
  Job                   job-retail-silver       job-retail-gold
  Task                  silver_transformation   gold_transformation
  Notebook              nb-silver               nb-gold
  Max concurrent runs   1                       1
  Queue enabled         true                    true
  run_date default      2026-12-12              2026-12-12
  Performance target    PERFORMANCE_OPTIMIZED   PERFORMANCE_OPTIMIZED

ADF passes the run date and controls the dependency between jobs. The master retrieves job/task run metadata and notebook output using Databricks Jobs APIs, checks that Silver has positive valid rows before Gold, and logs success metrics to SQL. Reusable failure logging is invoked for configured failure branches. The job exports contain no explicit compute specification, schedule, retry configuration or notification recipients; those settings cannot be inferred from the JSON alone. Workspace notebook paths are sanitized and must be replaced for deployment. The project uses Key Vault for the Databricks API token and an access connector for storage access; do not publish credentials.

## 6. Screenshot evidence

-   [Silver Notebook](../screenshots/databricks/01_silver_notebook.png)
-   [Silver Validation](../screenshots/databricks/02_silver_validation.png)
-   [Silver Quarantine](../screenshots/databricks/03_silver_quarantine.png)
-   [Gold Notebook](../screenshots/databricks/04_gold_notebook.png)
-   [Product Scd1](../screenshots/databricks/05_product_scd1.png)
-   [Customer Scd2](../screenshots/databricks/06_customer_scd2.png)
-   [Fact Orders](../screenshots/databricks/07_fact_orders.png)
-   [Daily Sales By City](../screenshots/databricks/08_daily_sales_by_city.png)
-   [Gold Validation](../screenshots/databricks/09_gold_validation.png)
-   [Databricks Jobs](../screenshots/databricks/10_databricks_jobs.png)
-   [Silver Job Success](../screenshots/databricks/11_silver_job_success.png)
-   [Gold Job Success](../screenshots/databricks/12_gold_job_success.png)

The screenshot files are reported saved by the project owner; the exact local files and image contents have not been independently verified in this review.

## 7. Known limitations and production improvements

  ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
  Current limitation                                                                                                 Recommended improvement (not implemented)
  ------------------------------------------------------------------------------------------------------------------ --------------------------------------------------------------------------------
  run_date unused; latest snapshot selection and full order scan                                                     Explicit date bounds and controlled replay/backfill

  Product deduplication is nondeterministic when same-day snapshots differ; timestamp ties also lack a tie-breaker   Stable source sequence or ingestion metadata

  Generic quarantine reason and overwrite strategy                                                                   Rule-level reasons and durable rejection history

  Independent Delta writes; validation after Gold writes                                                             Staged publication, recovery controls and stronger checks

  SCD2 string/Boolean flag inconsistency and date-only validity                                                      Verify schema, migrate explicitly, use effective timestamps and surrogate keys

  Facts use current product prices                                                                                   Preserve transaction price or use effective-dated pricing

  City aggregation uses current customer attributes                                                                  As-of join for historical attribution if required

  MERGE does not remove deleted or subsequently invalidated orders                                                   Explicit deletion/invalidation handling

  Full Silver scans, repeated Spark actions and aggregate overwrite                                                  Incremental processing and measured optimization

  Empty fact revenue may be null; float conversion can fail                                                          Explicit empty-input handling and decimal-safe output

  Hardcoded storage and environment-specific paths                                                                   External configuration and deployment parameters
  ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

## 8. Review status

This document describes the exported implementation, not a proposed rewrite. Both notebook exports and both sanitized job JSON files were inspected. The baseline metrics and change-test history come from prior project execution records and user confirmations; no live Spark execution, persisted schema inspection or fresh Azure test was performed for this document. Relative links assume the agreed repository layout. Verify them locally before publishing.
