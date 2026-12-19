# 09 — Testing and validation

Retail Orders Lakehouse | Functional test report | Baseline: 19 December 2026

## Scope and evidence status

This report consolidates previously recorded project tests and owner confirmations. It is not a new automated test execution. Local screenshot contents, live cloud state and post-refactor SQL records have not been independently checked for this report.

| ID | Scenario | Reported result |
|---|---|---|
| T01 | Initial full load | 9 source orders; 8 valid, 1 invalid; 20 items; revenue 1676 |
| T02 | No-change ingestion | Zero copied business rows; empty Parquet artifact possible |
| T03 | Insert orders 10 and 11 | Recovered misplaced Bronze records; 10 valid facts; revenue 2346 |
| T04 | Update order 2 quantity 5 to 6 | Fact count unchanged; revenue 2386 |
| T05 | Product SCD1 | Product 101 renamed; five dimension rows |
| T06 | Customer SCD2 | Asha Delhi expired; Gurgaon current; six versions |
| T07 | Invalid order 12, quantity -3 | Quarantine increased to two; valid count remained ten |
| T08 | Gold reconciliation | Initial fan-out failure fixed by current-customer join; revenue and counts reconciled |
| T09 | Intentional Silver failure | Silver failed, failure logged, Gold skipped; alert reported |
| T10 | Reusable logger and recovery | Standalone logger and Silver failure/recovery reported completed; other branches not individually retested |

## Final baseline

| Dataset / measure | Expected |
|---|---:|
| Source orders | 12 |
| Bronze order versions (correctly organized baseline) | 13 |
| Silver valid orders | 10 |
| Silver quarantined orders | 2 |
| Silver customers / products | 5 / 5 |
| Gold customer versions / current | 6 / 5 |
| Gold products | 5 |
| Gold facts / daily sales rows | 10 / 10 |
| Items sold | 25 |
| Revenue | 2386 |
| Order acceptance rate | 83.33% |

Quarantine IDs: 9 (unknown customer 99 and quantity 0), 12 (quantity -3). Silver asserts that deduplicated total equals valid plus quarantined. Gold asserts uniqueness of current customer IDs and equality of fact versus aggregate revenue and order counts.

| City | Orders | Items | Revenue |
|---|---:|---:|---:|
| Pune | 2 | 5 | 790 |
| Jaipur | 2 | 4 | 730 |
| Noida | 2 | 8 | 420 |
| Gurgaon | 3 | 6 | 330 |
| Mumbai | 1 | 2 | 116 |
| Total | 10 | 25 | 2386 |

## Regression history

- Incorrect Bronze folder naming was corrected and missing order records recovered via anti-join append. Old misplaced folders still require reconciliation before cleanup.
- Customer snapshot deduplication was changed to latest modified timestamp after a stale-city result.
- Joining all SCD2 versions caused revenue 2716 rather than 2386 (difference 330) and 13 rather than 10 aggregated orders. Filtering to current customers resolved the fan-out.
- Failure logging was refactored into a reusable child pipeline. Post-refactor evidence is based on owner confirmation, not a fresh inspection of SQL logs.

## Existing evidence index

- [Silver validation](../screenshots/databricks/02_silver_validation.png)
- [Quarantine](../screenshots/databricks/03_silver_quarantine.png)
- [Product SCD1](../screenshots/databricks/05_product_scd1.png)
- [Customer SCD2](../screenshots/databricks/06_customer_scd2.png)
- [Facts](../screenshots/databricks/07_fact_orders.png)
- [Daily sales](../screenshots/databricks/08_daily_sales_by_city.png)
- [Gold validation](../screenshots/databricks/09_gold_validation.png)
- [ADF success](../screenshots/adf/08_successful_execution.png)
- [ADF failure](../screenshots/adf/09_failure_execution.png)

## Release boundary

Functional learning-project scenarios have been exercised. Production readiness is not established: no load/stress benchmark, disaster recovery exercise, comprehensive security audit, delete propagation test, precision regression suite or all-branch failure injection is evidenced. See [design limitations](10_design_decisions_and_limitations.md).
