# 07 — Incremental loading and slowly changing dimensions

Retail Orders Lakehouse | Baseline: 19 December 2026

## Ingestion strategy

Customers, products and stores are copied as full snapshots by `pl-ingest-dims`. Orders use `pl-ingest-orders` and a persisted SQL watermark. Bronze stores Parquet under `retail/<table>/ingest_date=YYYY-MM-DD/`. The date labels the ingestion partition, not the business event date.

## Watermark algorithm

1. Read `last_modified` from `dbo.watermark` for `retail.orders`.
2. Read `MAX(modified_date)` from the source, defaulting to 1900-01-01 when empty.
3. Copy rows in the bounded interval `old_wm < modified_date <= new_wm`.
4. After successful Copy, call `dbo.usp_update_watermark` with the new watermark.
5. Return `rowsCopied` to the parent pipeline.

The two lookups run independently; Copy depends on both. Copy has two retries with a 60-second interval. The following SQL is a conceptual representation, not a replacement for the exported ADF expression:

```sql
SELECT * FROM retail.orders
WHERE modified_date > @old_wm AND modified_date <= @new_wm;
```

![Incremental ingestion](../screenshots/adf/03_incremental_ingestion.png)

## Silver processing and replay

Silver reads all order partitions and uses `row_number` over `order_id`, ordered by descending `modified_date`, to retain the latest version. Customer snapshots use a similar window within the latest ingestion date. Products use `dropDuplicates` on product ID. Valid orders require known customer and product IDs and positive quantity. Silver overwrites its four Delta outputs, including quarantine. Repeated ingestion can produce duplicate Bronze files but the latest-version selection reduces duplicate business records.

## Gold SCD Type 1

`dim_products` merges on `product_id`, updating matched records and inserting new records. Product 101 changed from Milk 1L to Fresh Milk 1L; price remained 60. The dimension retained five rows. This is current-state evidence, not a standalone proof of the prior value.

![Product dimension](../screenshots/databricks/05_product_scd1.png)

## Gold SCD Type 2

`dim_customer` compares current customer name and city using null-safe comparisons. Changed customers are staged twice: one row with the business key to expire the existing version, and one with a null merge key to insert a new current version. New customers are inserted. Unchanged customers remain current. The dates use processing time (`current_date`), not source effective timestamps.

| Customer | City | Start | End | Current |
|---|---|---|---|---|
| 1 — Asha | Delhi | 2026-12-11 | 2026-12-19 | False |
| 1 — Asha | Gurgaon | 2026-12-19 | NULL | True |

Final baseline: six versions, five current customers, one historical version.

![Customer history](../screenshots/databricks/06_customer_scd2.png)

## Fact upsert and reporting

`fact_orders` merges by order ID. Order 2 quantity changed from 5 to 6; reported revenue increased from 2346 to 2386. Fact amounts are recomputed using current product prices. City reporting joins only current customer records, preventing SCD history fan-out but reattributing past sales to current cities. Daily aggregates are overwritten.

## Operational limitations

- Watermark advancement follows Bronze Copy, not full master success; downstream recovery relies on retained Bronze data.
- A reported 2 ms watermark discrepancy remains unresolved. Verify timestamp precision and expression casing (`new_Wm` versus `new_wm`) before production use.
- No true historical backfill: notebook `run_date` widgets are not used for selection.
- Equal timestamps and same-day product snapshots lack deterministic tie-breakers.
- No hard-delete propagation or automatic removal of previously valid facts that later become invalid.
- Business-level replay is supported in the tested cases, not guaranteed exactly-once ingestion.

## Source references

[ADF ingestion](../adf/pipelines/pl-ingest-orders.json) · [Silver](../databricks/nb_silver.py) · [Gold](../databricks/nb_gold.py) · [ADF documentation](05_adf_pipelines.md)

Historical results are based on project test history; no new cloud execution was performed for this document.
