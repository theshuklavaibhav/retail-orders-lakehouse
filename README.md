# Retail Orders Lakehouse

An end-to-end Azure data engineering learning project implementing incremental retail ingestion, medallion architecture, dimensional transformations and operational monitoring.

## Architecture

![System architecture](architecture/architecture_diagram.png)

Azure SQL Database → Azure Data Factory → ADLS Gen2 Bronze (Parquet) → Azure Databricks Silver and Gold (Delta Lake). Azure Key Vault supports secret retrieval and Azure Monitor supports failure notifications.

## Implementation

- ADF master pipeline orchestrates full dimension snapshots, watermark-based order ingestion, Silver validation and Gold processing.
- Incremental ingestion uses a bounded modified-date window and advances the watermark after a successful copy.
- Silver uses PySpark to standardize customers, deduplicate orders and quarantine invalid records using referential and quantity checks.
- Gold uses Delta MERGE for product SCD Type 1, customer SCD Type 2 and order facts. Daily city sales are aggregated using current customer records.
- Reusable failure logging records pipeline execution failures in Azure SQL; Azure Monitor sends failure notifications.
- A daily ADF trigger is configured for 12:30 PM IST within its configured start/end window.

## Demonstrated results

These figures describe the established project test baseline, not live production metrics.

| Metric | Result |
|---|---:|
| Source orders | 12 |
| Valid orders | 10 |
| Quarantined orders | 2 |
| Product dimension records | 5 |
| Customer dimension versions | 6 |
| Current customer versions | 5 |
| Fact records | 10 |
| Daily city sales records | 10 |
| Items sold | 25 |
| Revenue | 2,386 |

## Repository layout

- `architecture/`: editable diagrams and PNG exports.
- `sql/`: source schema, seed data and metadata procedures.
- `adf/`: pipeline, dataset, linked service and trigger exports.
- `databricks/`: Silver and Gold notebooks and job configurations.
- `docs/`: technical documentation.
- `screenshots/`: implementation and execution evidence.

## Documentation

- [01_business_requirements](docs/01_business_requirements.md)
- [02_architecture](docs/02_architecture.md)
- [03_data_model](docs/03_data_model.md)
- [04_azure_infrastructure](docs/04_azure_infrastructure.md)
- [05_adf_pipelines](docs/05_adf_pipelines.md)
- [06_databricks_transformations](docs/06_databricks_transformations.md)
- [07_incremental_loading_and_scd](docs/07_incremental_loading_and_scd.md)
- [08_monitoring_and_recovery](docs/08_monitoring_and_recovery.md)
- [09_testing_and_validation](docs/09_testing_and_validation.md)
- [10_design_decisions_and_limitations](docs/10_design_decisions_and_limitations.md)

## Execution evidence

![Silver quarantine](screenshots/databricks/03_silver_quarantine.png)

![Customer history](screenshots/databricks/06_customer_scd2.png)

![Gold validation](screenshots/databricks/09_gold_validation.png)

![ADF successful execution](screenshots/adf/08_successful_execution.png)

## Reproduction

Provision Azure SQL, ADLS Gen2, ADF, Databricks, Key Vault and required identities. Apply the SQL scripts, configure storage permissions and linked services, import notebooks and jobs, then configure ADF dependencies and environment-specific parameters. Run ingestion and validate Silver and Gold outputs before enabling the trigger. Exports are reference configurations, not a turnkey deployment package. Replace environment identifiers and configure authentication securely; never commit credentials.

## Limitations

This is a learning-scale implementation. Known limitations include watermark timestamp precision, same-day product snapshot deduplication, full Silver scans, processing-date SCD history, current-price fact calculation, current-city attribution, incomplete failure-path testing and no atomic cross-table transaction. The run-date notebook parameter does not implement historical backfill. See the design decisions document for details.
