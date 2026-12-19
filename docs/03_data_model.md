# Retail Orders Lakehouse — Data Model and Data Dictionary

## 1. Document Information

| Attribute | Details |
|---|---|
| Project | Retail Orders Lakehouse |
| Document | Data Model and Data Dictionary |
| Version | 1.0 |
| Source Database | Azure SQL Database |
| Analytical Storage | Delta Lake |
| Modeling Approach | Dimensional Modeling |
| Last Updated | December 19, 2026 |

## 2. Data Model Overview

The Retail Orders Lakehouse organizes data into four logical categories:

- Operational source tables.
- Pipeline metadata tables.
- Validated Silver datasets.
- Analytical Gold datasets.

The analytical model uses an order fact table, customer and product dimensions, and a daily sales aggregation.

## 3. Dimensional Model Diagram

![Dimensional Data Model](../architecture/dimensional_model.png)

[Editable Dimensional Model](../architecture/dimensional_model.drawio)

## 4. Source System Data Dictionary

### 4.1 retail.customers

Stores customer master information.

**Grain:** One record per customer.

| Column | Data Type | Description |
|---|---|---|
| customer_id | INT | Unique customer identifier |
| name | String | Customer name |
| city | String | Customer city |
| modified_date | DATETIME2(3) | Last modification timestamp |

Primary key: customer_id.

Extraction strategy: Full snapshot.

### 4.2 retail.products

Stores product master information.

**Grain:** One record per product.

| Column | Data Type | Description |
|---|---|---|
| product_id | INT | Unique product identifier |
| name | String | Product name |
| category | String | Product category |
| price | DECIMAL(8,2) | Current unit price |

Primary key: product_id.

Extraction strategy: Full snapshot.

### 4.3 retail.orders

Stores operational retail transactions.

**Grain:** One record per order.

| Column | Data Type | Description |
|---|---|---|
| order_id | INT | Unique order identifier |
| customer_id | INT | Associated customer |
| product_id | INT | Purchased product |
| quantity | INT | Number of units purchased |
| order_date | DATE | Business transaction date |
| modified_date | DATETIME2(3) | Last modification timestamp |

Primary key: order_id.

Extraction strategy: Incremental loading.

Customer and product identifiers represent logical references. Referential validity is checked during Silver processing.

### 4.4 retail.stores

Stores store reference information.

Extraction strategy: Full snapshot.

The store dataset is ingested into Bronze but is not currently used in Silver transformations or Gold analytical modeling.

The detailed store schema must be confirmed against the source database.

## 5. Pipeline Metadata Data Dictionary

### 5.1 dbo.watermark

Maintains the incremental extraction boundary.

| Column | Logical Data Type | Description |
|---|---|---|
| table_name | String | Source table identifier |
| last_modified | DATETIME2(3) | Last successfully ingested modification boundary |

The watermark is updated after successful incremental order ingestion.

### 5.2 dbo.pipeline_log

Stores pipeline execution audit information.

| Column | Logical Data Type | Description |
|---|---|---|
| log_id | Integer | Unique audit record identifier |
| pipeline_name | String | Executed pipeline name |
| run_id | String | ADF execution identifier |
| status | String | Execution status |
| rows_processed | Integer | Reported processing count |
| message | String | Processing metrics or failure information |
| logged_at | Timestamp | Audit record creation time |

## 6. Bronze Data Model

The Bronze layer preserves extracted source records in Parquet format.

| Dataset | Loading Strategy | Logical Grain |
|---|---|---|
| customers | Full snapshot | Customer per extracted snapshot |
| products | Full snapshot | Product per extracted snapshot |
| stores | Full snapshot | Store per extracted snapshot |
| orders | Incremental | Extracted order version |

### Partitioning

Bronze datasets are organized using ingestion-date partitions.

Example:

```
bronze/retail/orders/ingest_date=2026-12-19/
```

Multiple versions of an order may exist across Bronze files.

The combination of order_id and modified_date is used to identify transaction versions during processing and recovery.

## 7. Silver Data Model

### 7.1 Silver Customers

| Column | Description |
|---|---|
| customer_id | Unique customer identifier |
| name | Standardized customer name |
| city | Standardized customer city |
| modified_date | Source modification timestamp |

Grain: One record per customer.

Transformation rules:

- Trim customer name and city.
- Standardize capitalization.
- Select the latest customer version using modified_date.

### 7.2 Silver Products

| Column | Description |
|---|---|
| product_id | Unique product identifier |
| name | Product name |
| category | Product category |
| price | Current unit price |

Grain: One record per product.

Duplicate product identifiers are removed.

Deterministic selection of multiple same-day product versions remains a future enhancement.

### 7.3 Silver Orders

| Column | Description |
|---|---|
| order_id | Unique order identifier |
| customer_id | Valid customer reference |
| product_id | Valid product reference |
| quantity | Positive purchased quantity |
| order_date | Transaction date |
| modified_date | Source modification timestamp |

Grain: One latest valid record per order.

Transformation rules:

- Select the latest order version.
- Validate customer existence.
- Validate product existence.
- Validate positive quantity.
- Exclude rejected transactions.

### 7.4 Silver Quarantine Orders

Contains rejected order records and associated rejection metadata.

| Attribute | Description |
|---|---|
| Source order attributes | Original transaction information |
| Rejection information | General reason for rejection |
| quarantined_at | Quarantine processing timestamp |

Grain: One rejected latest order record.

The quarantine dataset is overwritten during Silver processing and is not an append-only rejection history.

## 8. Gold Dimensional Model

### 8.1 Customer Dimension

Dataset: dim_customer

Modeling strategy: Slowly Changing Dimension Type 2.

| Column | Logical Data Type | Description |
|---|---|---|
| customer_id | Integer | Customer business key |
| name | String | Customer name |
| city | String | Customer city |
| start_date | Date | Version activation date |
| end_date | Date | Version expiration date |
| is_current | Boolean | Current version indicator |

Grain: One record per customer attribute version.

Business key: customer_id.

Tracked attributes:

- Customer name.
- Customer city.

When a tracked attribute changes:

1. Expire the previous current record.
2. Set its end_date.
3. Set is_current to false.
4. Insert a new current record.

Each customer must have exactly one current version.

The implementation does not generate a separate customer surrogate key.

### 8.2 Product Dimension

Dataset: dim_products

Modeling strategy: Slowly Changing Dimension Type 1.

| Column | Logical Data Type | Description |
|---|---|---|
| product_id | Integer | Product business key |
| name | String | Latest product name |
| category | String | Latest product category |
| price | Decimal | Latest unit price |

Grain: One record per product.

Business key: product_id.

Existing product attributes are overwritten when changes occur.

Historical product attribute versions are not retained.

### 8.3 Order Fact

Dataset: fact_orders

| Column | Logical Data Type | Description |
|---|---|---|
| order_id | Integer | Unique order identifier |
| customer_id | Integer | Customer business key |
| product_id | Integer | Product business key |
| quantity | Integer | Number of purchased units |
| amount | Numeric | Calculated transaction revenue |
| order_date | Date | Business transaction date |
| modified_date | Timestamp | Source modification timestamp |

Grain: One record per processed valid order.

Merge key: order_id.

Revenue calculation:

```
amount = quantity × product price
```

The fact dataset is maintained using Delta MERGE.

The current implementation uses the latest available product price, not a historical transaction-time price.

### 8.4 Daily Sales by City

Dataset: daily_sales_by_city

| Column | Logical Data Type | Description |
|---|---|---|
| order_date | Date | Transaction date |
| city | String | Current customer city |
| Daily_Revenue | Numeric | Total transaction revenue |
| Total_Daily_Orders | Integer | Number of orders |
| Total_Item_Sold | Integer | Total purchased units |

Grain: One record per order_date and city combination.

Logical composite key:

- order_date
- city

The aggregation is rebuilt during Gold processing.

## 9. Logical Relationships

| Parent Dataset | Child Dataset | Relationship |
|---|---|---|
| Current customer dimension | fact_orders | One-to-many |
| Product dimension | fact_orders | One-to-many |
| fact_orders | daily_sales_by_city | Many-to-one aggregation |

These relationships are logical rather than enforced relational foreign-key constraints.

Joining the complete historical customer dimension using customer_id alone can duplicate fact records.

The analytical aggregation therefore uses only current customer dimension records.

## 10. Source-to-Target Mapping

| Source Attribute | Target Attribute | Transformation |
|---|---|---|
| customers.customer_id | dim_customer.customer_id | Direct mapping |
| customers.name | dim_customer.name | Trim and standardize |
| customers.city | dim_customer.city | Trim and standardize |
| products.product_id | dim_products.product_id | Direct mapping |
| products.name | dim_products.name | Latest value |
| products.category | dim_products.category | Latest value |
| products.price | dim_products.price | Latest value |
| orders.order_id | fact_orders.order_id | Latest valid version |
| orders.customer_id | fact_orders.customer_id | Reference validation |
| orders.product_id | fact_orders.product_id | Reference validation |
| orders.quantity | fact_orders.quantity | Positive quantity validation |
| orders.order_date | fact_orders.order_date | Direct mapping |
| orders.modified_date | fact_orders.modified_date | Latest version timestamp |
| quantity and price | fact_orders.amount | Multiplication |
| Current customer city | daily_sales_by_city.city | Current dimension join |
| fact_orders.amount | Daily_Revenue | SUM |
| fact_orders.order_id | Total_Daily_Orders | COUNT |
| fact_orders.quantity | Total_Item_Sold | SUM |

## 11. Derived Attributes

| Attribute | Derivation |
|---|---|
| amount | quantity multiplied by current product price |
| start_date | Processing date when dimension version is activated |
| end_date | Processing date when dimension version is expired |
| is_current | Active customer version indicator |
| Daily_Revenue | Sum of order amounts |
| Total_Daily_Orders | Count of order identifiers |
| Total_Item_Sold | Sum of quantities |
| quarantined_at | Current processing timestamp |

## 12. Data Quality Rules

| Rule ID | Validation Rule | Expected Behavior |
|---|---|---|
| DQ-01 | Customer reference exists | Reject invalid order |
| DQ-02 | Product reference exists | Reject invalid order |
| DQ-03 | Quantity greater than zero | Reject invalid order |
| DQ-04 | Latest order version selected | Remove older versions |
| DQ-05 | Current customer identifier is unique | Fail Gold validation on duplication |
| DQ-06 | Valid and rejected counts reconcile | Fail Silver validation on mismatch |
| DQ-07 | Fact and aggregate revenue reconcile | Fail Gold validation on mismatch |
| DQ-08 | Fact and aggregate order counts reconcile | Fail Gold validation on mismatch |

## 13. Slowly Changing Dimension Example

### Customer City Change

| customer_id | name | city | start_date | end_date | is_current |
|---|---|---|---|---|---|
| 1 | Asha | Delhi | 2026-12-11 | 2026-12-19 | false |
| 1 | Asha | Gurgaon | 2026-12-19 | NULL | true |

The customer dimension preserves both historical and current records.

Daily sales reporting uses Gurgaon as the current city.

### Product Name Change

| Attribute | Previous Value | Current Value |
|---|---|---|
| product_id | 101 | 101 |
| name | Milk 1L | Fresh Milk 1L |
| price | 60 | 60 |

The product dimension retains only the updated product record.

## 14. Final Dataset Record Counts

| Dataset | Record Count |
|---|---:|
| Source customers | 5 |
| Source products | 5 |
| Source orders | 12 |
| Bronze order versions | 13 |
| Distinct Bronze orders | 12 |
| Silver customers | 5 |
| Silver products | 5 |
| Silver valid orders | 10 |
| Silver quarantined orders | 2 |
| Gold customer dimension | 6 |
| Current customer versions | 5 |
| Historical customer versions | 1 |
| Gold product dimension | 5 |
| Gold fact orders | 10 |
| Gold daily sales | 10 |

## 15. Final Business Metrics

| City | Orders | Items Sold | Revenue |
|---|---:|---:|---:|
| Pune | 2 | 5 | 790.00 |
| Jaipur | 2 | 4 | 730.00 |
| Noida | 2 | 8 | 420.00 |
| Gurgaon | 3 | 6 | 330.00 |
| Mumbai | 1 | 2 | 116.00 |
| Total | 10 | 25 | 2386.00 |

## 16. Data Reconciliation

### Order Reconciliation

```
Distinct orders = Valid orders + Quarantined orders

12 = 10 + 2
```

### Revenue Reconciliation

```
Fact revenue = Aggregated revenue

2386.00 = 2386.00

Difference = 0.00
```

### Data Quality Percentage

```
Data quality rate = Valid orders / Distinct orders × 100

                 = 10 / 12 × 100

                 = 83.33%
```

## 17. Invalid Transaction Examples

| Order ID | Invalid Attribute | Reason |
|---|---|---|
| 9 | customer_id = 99, quantity = 0 | Unknown customer and non-positive quantity |
| 12 | quantity = -3 | Negative quantity |

Both transactions are retained in Silver quarantine and excluded from the validated order dataset.

## 18. Data Model Limitations

1. Customer surrogate keys are not implemented.
2. Historical transaction-time customer joins are not implemented.
3. Historical product pricing is not maintained.
4. Source deletions are not propagated.
5. Previously valid fact records that become invalid are not automatically removed.
6. Store dimensions are not integrated into Gold.
7. A separate calendar dimension is not implemented.
8. Product snapshot deduplication is not fully deterministic.
9. Customer SCD effective dates represent processing dates.
10. Logical relationships are not enforced foreign-key constraints.
11. Quarantine does not retain a complete historical rejection audit.

## 19. Future Data Model Enhancements

- Customer surrogate keys.
- Date dimension.
- Store dimension.
- Historical dimension lookups.
- Transaction-time product pricing.
- Detailed rejection reason codes.
- Historical quarantine retention.
- Source deletion handling.
- Fact invalidation handling.
- Deterministic snapshot version selection.
- Automated schema validation.

## 20. Conclusion

The Retail Orders Lakehouse implements a dimensional analytical model using Delta Lake, customer SCD Type 2, product SCD Type 1, an order fact dataset and daily sales aggregation.

The model supports validated order processing, customer history preservation, product attribute updates, city-level revenue analysis and analytical reconciliation.

The final functional testing dataset demonstrates consistent analytical results with ten valid orders, twenty-five purchased units and total revenue of 2386.00.

---

**End of Data Model and Data Dictionary Document**