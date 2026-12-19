# Retail Orders Lakehouse — Technical Architecture

## 1. Document Information

| Attribute | Details |
|---|---|
| Project | Retail Orders Lakehouse |
| Document Type | Technical Architecture |
| Version | 1.0 |
| Cloud Platform | Microsoft Azure |
| Architecture Pattern | Medallion Architecture |
| Processing Model | Batch Processing |
| Ingestion Strategy | Full Snapshot and Incremental Loading |
| Compute Engine | Azure Databricks Serverless |
| Last Updated | December 19, 2026 |

---

## 2. Architecture Overview

The Retail Orders Lakehouse implements an end-to-end cloud data engineering architecture designed to transform operational retail data into validated, business-ready analytical datasets.

The architecture separates data ingestion, storage, transformation, orchestration, security and monitoring into independent components.

The solution uses Medallion Architecture to progressively improve data quality through three logical layers:

- Bronze: Raw source data.
- Silver: Cleaned and validated data.
- Gold: Business-ready analytical data.

Azure Data Factory orchestrates the complete workflow, while Azure Databricks performs distributed data processing using PySpark and Delta Lake.

---

## 3. End-to-End System Architecture

![System Architecture](../architecture/architecture_diagram.png)

[Editable Architecture Diagram](../architecture/architecture_diagram.drawio)

The architecture consists of the following major components:

| Component | Responsibility |
|---|---|
| Azure SQL Database | Operational source and metadata storage |
| Azure Data Factory | Data ingestion and orchestration |
| Azure Data Lake Storage Gen2 | Centralized lakehouse storage |
| Azure Databricks | Distributed data transformations |
| Azure Key Vault | Secret management |
| Azure Managed Identity | Secure resource authentication |
| Unity Catalog | Governed Databricks storage access |
| Azure Monitor | Pipeline failure monitoring |
| Azure Monitor Action Group | Email failure notifications |

---

## 4. Architectural Design Principles

### 4.1 Separation of Concerns

Data ingestion, transformation, storage and monitoring are implemented as separate components.

This improves maintainability, troubleshooting and extensibility.

### 4.2 Separation of Storage and Compute

Azure Data Lake Storage Gen2 provides persistent storage, while Azure Databricks provides processing capabilities.

Compute resources can execute independently of the underlying data storage.

### 4.3 Incremental Processing

Order ingestion uses modification timestamps and persistent watermarks to reduce unnecessary source extraction.

Dimension datasets use full snapshot ingestion.

### 4.4 Progressive Data Refinement

Data quality improves as records move through Bronze, Silver and Gold layers.

### 4.5 Business-Level Idempotency

Repeated processing of unchanged source data should not create duplicate analytical records.

Raw Bronze files may accumulate across executions, while downstream deduplication and Delta MERGE operations maintain business-level consistency.

### 4.6 Observability

Pipeline execution status, processing metrics and failure information are captured through SQL audit logging and Azure Monitor.

### 4.7 Security

Managed identities, Azure Key Vault and Unity Catalog are used to reduce direct credential handling and control resource access.

---

## 5. Azure Infrastructure

| Resource | Resource Name | Purpose |
|---|---|---|
| Resource Group | rg-retail-project | Resource organization |
| Azure SQL Server | sql-retail-project | Logical database server |
| Azure SQL Database | sql-db-retail-project | Operational source and metadata |
| Storage Account | stretailproject | Lakehouse storage |
| Azure Data Factory | adf-retail-project-vs | Ingestion and orchestration |
| Azure Databricks | Databricks workspace | Data processing |
| Databricks Access Connector | ac-retail-databricks | Managed storage authentication |
| Azure Key Vault | Project Key Vault | Secret management |
| Azure Monitor Alert | retail-fail-alert | Pipeline failure detection |
| Action Group | ag-retail-pipeline-alerts | Email notifications |

The architecture supports a controlled Azure learning environment using managed cloud services.

Sensitive credentials, access tokens and storage keys are excluded from project documentation.

---

## 6. Source System Architecture

Azure SQL Database acts as the operational source system.

### 6.1 Business Tables

| Table | Description | Extraction Strategy |
|---|---|---|
| retail.customers | Customer master data | Full snapshot |
| retail.products | Product master data | Full snapshot |
| retail.stores | Store reference data | Full snapshot |
| retail.orders | Retail transactions | Incremental |

### 6.2 Metadata Tables

| Table | Purpose |
|---|---|
| dbo.watermark | Persistent incremental extraction boundary |
| dbo.pipeline_log | Pipeline execution audit records |

### 6.3 Stored Procedures

| Stored Procedure | Purpose |
|---|---|
| dbo.usp_update_watermark | Updates the order extraction watermark |
| dbo.usp_log_run | Inserts pipeline execution audit records |

Operational metadata is maintained separately from business tables.

---

## 7. End-to-End Data Flow

![Data Flow Diagram](../architecture/data_flow_diagram.png)

[Editable Data Flow Diagram](../architecture/data_flow_diagram.drawio)

The data lifecycle consists of the following stages:

1. Extract dimension snapshots from Azure SQL Database.
2. Retrieve the previous order watermark.
3. Determine the upper extraction boundary.
4. Extract newly inserted and modified order records.
5. Write source records into Bronze Parquet files.
6. Update the watermark after successful order ingestion.
7. Read Bronze datasets using Azure Databricks.
8. Clean and deduplicate source records.
9. Validate customer references, product references and quantities.
10. Separate valid and invalid transactions.
11. Write validated and quarantined datasets into Silver Delta storage.
12. Maintain customer and product dimensions.
13. Generate and merge order fact records.
14. Aggregate daily sales by current customer city.
15. Reconcile analytical revenue and order counts.
16. Capture processing metrics and execution status.

Invalid transactions are retained in quarantine and excluded from the normal Gold processing path.

---

## 8. Data Ingestion Architecture

Azure Data Factory provides reusable and parameterized ingestion pipelines.

### 8.1 Dimension Ingestion

Pipeline: `pl-ingest-dims`

The pipeline extracts complete snapshots of customer, product and store tables.

A ForEach activity iterates through the configured source table list.

Parameterized source and sink datasets support reusable extraction logic.

Dimension snapshots are written into date-partitioned Bronze directories.

### 8.2 Incremental Order Ingestion

Pipeline: `pl-ingest-orders`

The pipeline retrieves the previous watermark and determines the latest available source modification timestamp.

The extraction condition is:

```sql
WHERE modified_date > previous_watermark
  AND modified_date <= new_watermark
```

This condition identifies records inserted or updated within the extraction window.

The watermark is updated only after the Copy activity succeeds.

The watermark represents successful source ingestion rather than successful completion of the entire downstream lakehouse workflow.

### 8.3 Parameterized Datasets

| Dataset | Responsibility |
|---|---|
| ds_sql_table | Parameterized SQL source |
| ds_adls_parquet | Parameterized Parquet destination |

Dataset parameters support dynamic source tables, storage containers and destination directories.

### 8.4 Ingestion Partitioning

Example order destination:

```text
retail/orders/ingest_date=2026-12-19/
```

The ingestion date represents the processing partition and is independent of the business order date.

---

## 9. Storage Architecture

Azure Data Lake Storage Gen2 provides persistent storage for the Medallion layers.

### 9.1 Storage Containers

```text
stretailproject/
├── bronze/
│   └── retail/
│       ├── customers/
│       ├── products/
│       ├── stores/
│       └── orders/
├── silver/
│   └── retail/
│       ├── customers/
│       ├── products/
│       ├── orders/
│       └── quarantine_orders/
└── gold/
    └── retail/
        ├── dim_customer/
        ├── dim_products/
        ├── fact_orders/
        └── daily_sales_by_city/
```

### 9.2 Storage Formats

| Layer | Format | Write Strategy |
|---|---|---|
| Bronze | Parquet | Append raw extraction files |
| Silver | Delta Lake | Overwrite transformed datasets |
| Gold dimensions | Delta Lake | MERGE |
| Gold fact | Delta Lake | MERGE |
| Gold aggregation | Delta Lake | Overwrite |
| Quarantine | Delta Lake | Overwrite current rejected dataset |

Delta Lake provides transactional table operations and supports reliable updates to dimensional and fact datasets.

Individual Delta table operations are transactional. The complete multi-table workflow is not implemented as one atomic transaction.

---

## 10. Bronze Layer Architecture

The Bronze layer retains raw operational data.

### Responsibilities

- Preserve source attributes.
- Retain extracted transaction versions.
- Organize data using ingestion-date partitions.
- Provide a replayable source for downstream transformations.
- Separate raw ingestion from business transformation logic.

### Characteristics

| Property | Implementation |
|---|---|
| Storage format | Apache Parquet |
| Data quality | Raw |
| Deduplication | Not performed |
| Order history | Retained |
| Partitioning | Ingestion date |
| Processing engine | Azure Data Factory |

The Bronze layer may contain multiple versions of the same order identifier.

This behavior is expected because updated transactions are appended rather than replacing previously extracted records.

---

## 11. Silver Layer Architecture

Notebook: `nb-silver`

Job: `job-retail-silver`

Task: `silver_transformation`

The Silver layer converts raw Bronze data into standardized and validated datasets.

### 11.1 Customer Processing

Customer names and city attributes are trimmed and standardized.

When multiple customer versions are available within the selected snapshot, the latest record is selected using the customer modification timestamp.

### 11.2 Product Processing

Product records are deduplicated using product_id.

Deterministic selection between multiple same-day product snapshots remains a future enhancement.

### 11.3 Order Processing

Order records are deduplicated using a PySpark window function.

The window partitions records by order_id and sorts them by modified_date in descending order.

Only the latest version of each order is retained.

### 11.4 Data Quality Validation

An order is considered valid when:

- Its customer identifier exists in the customer dataset.
- Its product identifier exists in the product dataset.
- Its quantity is greater than zero.

Invalid records are excluded from the validated order dataset.

### 11.5 Quarantine Processing

Invalid transactions are written into:

```text
silver/retail/quarantine_orders/
```

The quarantine dataset includes rejection information and a processing timestamp.

The current implementation uses a general rejection description rather than separate detailed reason codes for every validation rule.

### 11.6 Silver Reconciliation

The notebook validates the following relationship:

```text
Distinct latest orders = Valid orders + Quarantined orders
```

### 11.7 Notebook Output

The Silver notebook returns execution status and processing metrics to the orchestration workflow.

Example:

```json
{
  "status": "succeeded",
  "rows_valid": 10,
  "rows_bad": 2
}
```

---

## 12. Gold Layer Architecture

Notebook: `nb-gold`

Job: `job-retail-gold`

Task: `gold_transformation`

The Gold layer provides analytical datasets derived from validated Silver data.

### 12.1 Product Dimension

SCD strategy: Type 1.

Product records are maintained using Delta MERGE operations.

Existing product attributes are updated, while new products are inserted.

Historical product attribute versions are not retained.

### 12.2 Customer Dimension

SCD strategy: Type 2.

Changes to customer name or city create new historical dimension versions.

The previous version is marked inactive and assigned an end date.

The new version becomes the current customer record.

History is maintained using:

- start_date
- end_date
- is_current

Effective dates represent processing-time changes.

### 12.3 Order Fact

The order fact dataset combines validated order information with product pricing.

Revenue is calculated as:

```text
amount = quantity × product price
```

Delta MERGE maintains one fact record per processed valid order identifier.

The current implementation uses the latest product price rather than historical transaction-time pricing.

### 12.4 Daily Sales Aggregation

Daily sales are grouped by:

- order_date
- Current customer city

The aggregation produces:

- Daily_Revenue
- Total_Daily_Orders
- Total_Item_Sold

Only current customer dimension records participate in this aggregation.

This prevents duplicate matches caused by historical SCD Type 2 records.

### 12.5 Gold Validation

The Gold notebook validates:

- Fact revenue equals aggregated revenue.
- Fact order count equals aggregated order count.
- Current customer identifiers are unique.

### 12.6 Notebook Output

Example:

```json
{
  "status": "succeeded",
  "fact_rows": 10,
  "sales_rows": 10,
  "total_revenue": 2386.0
}
```

---

## 13. Dimensional Data Model

![Dimensional Model](../architecture/dimensional_model.png)

[Editable Dimensional Model](../architecture/dimensional_model.drawio)

The Gold layer implements a fact-and-dimension analytical model.

### 13.1 Dataset Grain

| Dataset | Grain |
|---|---|
| Customer dimension | One record per customer attribute version |
| Product dimension | One record per product |
| Fact orders | One record per processed valid order |
| Daily sales by city | One record per order date and current customer city |

### 13.2 Logical Relationships

| Relationship | Cardinality |
|---|---|
| Current customer dimension to order fact | One-to-many |
| Product dimension to order fact | One-to-many |
| Order fact to daily sales aggregation | Many-to-one grouping |

The complete historical customer dimension cannot be joined to the fact dataset using customer_id alone without potentially producing multiple matches.

The current analytical implementation filters the customer dimension to active records before performing the city-level aggregation.

These relationships are logical and are not enforced relational foreign-key constraints.

### 13.3 Modeling Limitations

The current model does not use customer surrogate keys or historical transaction-time dimension joins.

It therefore supports current-city reporting rather than historical city attribution.

---

## 14. Pipeline Orchestration Architecture

![ADF Orchestration](../architecture/orchestration_diagram.png)

[Editable Orchestration Diagram](../architecture/orchestration_diagram.drawio)

The master pipeline coordinates ingestion, transformation, validation and logging.

Pipeline: `pl-master`

### 14.1 Main Execution Sequence

```text
Set Run_date
    ↓
Run_dimensions
    ↓
Run orders
    ↓
Run Silver
    ↓
Get Databricks Token
    ↓
Get Silver Run
    ↓
Get Silver Output
    ↓
Capture Silver Output
    ↓
Validate Silver
    ↓
Run Gold
    ↓
Get Gold Run
    ↓
Get Gold Output
    ↓
Capture Gold Output
    ↓
Log Success
```

Configured failure branches execute when critical activities fail.

### 14.2 Pipeline Parameters

| Parameter | Type | Purpose |
|---|---|---|
| pRunDate | String | Automatic or manually supplied ingestion date |
| pLoadDate | String | Child pipeline ingestion partition |
| pTable | Array | Dimension table configuration |

### 14.3 Master Pipeline Variables

| Variable | Purpose |
|---|---|
| vRunDate | Resolved ingestion date |
| vSilver | Silver notebook output |
| vGold | Gold notebook output |

### 14.4 Silver Validation Gate

The master pipeline evaluates the number of valid orders returned by the Silver notebook.

Gold processing proceeds when the valid order count is greater than zero.

Otherwise, the configured validation branch fails the workflow.

### 14.5 Concurrency Control

Master pipeline concurrency is configured to one.

This prevents overlapping master pipeline executions.

---

## 15. Databricks Compute Architecture

The project uses Azure Databricks Serverless Compute.

ADF invokes configured Databricks jobs rather than directly managing persistent Spark clusters.

| Job | Notebook | Responsibility |
|---|---|---|
| job-retail-silver | nb-silver | Data cleaning and validation |
| job-retail-gold | nb-gold | Dimensional modeling and aggregation |

The processing environment uses:

- Apache Spark.
- PySpark DataFrames.
- Window functions.
- Delta Lake.
- Delta MERGE operations.
- Notebook execution outputs.

ADF passes the resolved ingestion date as a Databricks job parameter.

---

## 16. Databricks Jobs API Integration

ADF retrieves notebook execution metrics through the Databricks Jobs API.

The integration follows these steps:

1. Retrieve the Databricks access token from Azure Key Vault.
2. Obtain the Databricks job run identifier.
3. Retrieve job run details.
4. Extract the task run identifier.
5. Retrieve notebook execution output.
6. Store the returned JSON in an ADF variable.
7. Evaluate processing metrics and validation conditions.

### API Endpoints

```text
GET /api/2.1/jobs/runs/get
GET /api/2.1/jobs/runs/get-output
```

The current integration assumes a single relevant task in each transformation job.

---

## 17. Security Architecture

### 17.1 Azure Key Vault

Azure Key Vault stores the Databricks access token used by ADF for Jobs API requests.

ADF retrieves the token through authenticated Web activities.

Sensitive activity inputs and outputs are protected where configured.

### 17.2 Azure Data Factory Managed Identity

The ADF managed identity is granted the required permission to retrieve the configured Key Vault secret.

This avoids embedding the token directly in pipeline expressions.

### 17.3 Databricks Access Connector

The Azure Databricks Access Connector provides a managed identity for storage access.

The identity is granted the required Azure Storage permissions.

### 17.4 Unity Catalog

Unity Catalog external locations provide governed access to Bronze, Silver and Gold storage.

Databricks uses these storage access configurations to read and write lakehouse datasets.

### 17.5 Credential Management

Access tokens, passwords and storage keys must not be committed to GitHub.

Exported notebooks, linked services and pipeline definitions must be reviewed before publication.

---

## 18. Monitoring and Observability

The monitoring architecture combines SQL audit logging and Azure Monitor.

### 18.1 SQL Audit Logging

Pipeline execution records are stored in:

```text
dbo.pipeline_log
```

Captured information includes:

- Pipeline name.
- Run identifier.
- Execution status.
- Processed record count.
- Execution message.
- Logging timestamp.

Successful execution messages contain Silver and Gold processing metrics.

Configured failure messages contain activity names and error details.

### 18.2 Azure Monitor

Alert rule: `retail-fail-alert`

The alert monitors failed Azure Data Factory pipeline runs.

When the configured failure condition is met, Azure Monitor invokes the associated Action Group.

### 18.3 Action Group

Action Group: `ag-retail-pipeline-alerts`

The Action Group sends email notifications to configured recipients.

### 18.4 Operational Troubleshooting

ADF Monitor, Databricks job execution history and SQL audit logs provide complementary information for failure investigation.

---

## 19. Scheduling and Automation

The master pipeline supports scheduled and manual execution.

Trigger: `tr-retail-daily`

The trigger provides recurring daily batch execution.

When pRunDate is set to AUTO, the pipeline resolves the current UTC date.

When an explicit date is supplied, the pipeline uses that date for ingestion partition naming and execution metadata.

Parameterized execution does not reconstruct historical source data and should not be described as true historical backfill.

---

## 20. Failure Handling and Recovery

The orchestration workflow includes retry policies and configured failure-handling branches.

When a critical transformation fails:

1. The affected activity may retry according to its configured policy.
2. Dependent success-path activities do not execute.
3. Configured failure logging captures the execution error.
4. The pipeline is marked failed.
5. Azure Monitor can generate a failure notification.
6. The underlying issue is investigated and corrected.
7. The affected workflow is re-executed.

Bronze data remains available for downstream recovery after successful ingestion.

Delta MERGE operations and Silver deduplication help prevent duplicate business records during recovery.

Recovery does not guarantee atomic rollback across multiple Delta tables.

---

## 21. Final Architecture Validation

The following metrics represent the final functional testing dataset.

| Metric | Validated Result |
|---|---:|
| Source orders | 12 |
| Bronze order versions | 13 |
| Distinct Bronze orders | 12 |
| Silver valid orders | 10 |
| Silver quarantined orders | 2 |
| Gold customer dimension records | 6 |
| Current customer records | 5 |
| Historical customer records | 1 |
| Gold product dimension records | 5 |
| Gold fact records | 10 |
| Gold daily sales records | 10 |
| Total items sold | 25 |
| Total revenue | 2386.00 |
| Revenue reconciliation difference | 0.00 |
| Data quality rate | 83.33% |

These results represent a controlled synthetic test dataset rather than production-scale performance measurements.

---

## 22. Architectural Decisions and Trade-offs

| Decision | Reason | Trade-off |
|---|---|---|
| Medallion Architecture | Progressive data refinement | Additional storage and processing layers |
| Parquet in Bronze | Efficient raw file storage | No Delta transaction log |
| Delta Lake in Silver and Gold | Transactional updates and MERGE support | Additional table maintenance |
| Watermark-based ingestion | Simple incremental extraction | Depends on reliable timestamps |
| Full dimension snapshots | Simpler dimension extraction | Repeated data movement |
| Serverless Databricks | Reduced infrastructure management | Compute configuration limitations |
| SCD Type 1 for products | Maintain latest product attributes | No historical product versions |
| SCD Type 2 for customers | Preserve customer changes | More complex dimension joins |
| Current-city aggregation | Prevent historical dimension fan-out | Historical city attribution unavailable |
| SQL audit logging | Centralized execution records | Additional metadata dependency |
| ADF concurrency control | Prevent overlapping master runs | Limits parallel master executions |

---

## 23. Known Architectural Limitations

The following limitations remain documented for future improvement:

1. Watermark timestamp precision discrepancy.
2. Non-deterministic product version selection within same-day snapshots.
3. Historical incorrectly named Bronze directories requiring reconciliation.
4. Incomplete failure logging coverage across all activity types.
5. Corrected Gold failure logging configuration requiring independent retesting.
6. Full Silver dataset processing rather than incremental transformation.
7. No source deletion propagation.
8. No automatic removal of previously valid fact records that become invalid.
9. No historical transaction-time product pricing.
10. No historical customer city attribution.
11. No customer surrogate keys.
12. No true historical backfill mechanism.
13. No atomic transaction across the complete Gold workflow.
14. No enterprise-scale performance benchmarking.
15. No automated infrastructure deployment or CI/CD implementation.

### Diagram Corrections Deferred

The system architecture diagram has two minor representation improvements pending:

- The monitoring relationship should explicitly originate from Azure Data Factory.
- The quarantine dataset should be shown within the ADLS Gen2 storage boundary.

These diagram corrections do not change the implemented processing architecture.

---

## 24. Architecture Deliverables

```text
architecture/
├── architecture_diagram.drawio
├── architecture_diagram.png
├── data_flow_diagram.drawio
├── data_flow_diagram.png
├── orchestration_diagram.drawio
├── orchestration_diagram.png
├── dimensional_model.drawio
└── dimensional_model.png
```

The Draw.io files provide editable architecture sources.

The PNG files provide visual references for GitHub and technical documentation.

---

## 25. Future Architecture Enhancements

Potential improvements include:

- Precision-safe watermark processing.
- Deterministic dimension snapshot selection.
- Change Data Capture.
- Incremental Silver transformations.
- Historical dimension joins.
- Transaction-time pricing.
- Surrogate key implementation.
- Dedicated backfill pipelines.
- Comprehensive failure handling.
- Automated data quality frameworks.
- Delta Lake optimization.
- Power BI integration.
- Infrastructure as Code.
- CI/CD automation.
- Enhanced governance and lineage.
- Cloud cost optimization.
- Enterprise-scale performance testing.

---

## 26. Conclusion

The Retail Orders Lakehouse demonstrates a modular cloud data engineering architecture integrating Azure SQL Database, Azure Data Factory, Azure Data Lake Storage Gen2 and Azure Databricks.

The architecture supports incremental ingestion, progressive data refinement, transaction validation, dimensional modeling, automated orchestration and operational monitoring.

Functional testing demonstrated successful processing of inserted and updated transactions, historical customer tracking, product attribute updates, invalid transaction quarantine and failure recovery.

The architecture provides a practical foundation for developing more scalable and production-ready Azure data engineering solutions.

---

**End of Technical Architecture Document**