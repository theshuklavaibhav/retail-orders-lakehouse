# Business Requirements Document (BRD)

# Retail Orders Lakehouse — Azure Data Engineering Project

## Document Information

| Attribute | Details |
|---|---|
| Project Name | Retail Orders Lakehouse |
| Document Type | Business Requirements Document |
| Version | 1.0 |
| Project Category | Cloud Data Engineering |
| Cloud Platform | Microsoft Azure |
| Architecture | Medallion Architecture |
| Processing Type | Batch Processing |
| Project Status | Implemented and Functionally Tested |
| Last Updated | December 19, 2026 |

---

## 1. Executive Summary

The Retail Orders Lakehouse is an end-to-end cloud data engineering solution designed to ingest, process, transform and analyze retail transactional data using Microsoft Azure services.

The project addresses common challenges associated with operational retail data, including duplicate records, invalid transactions, incremental data extraction, historical attribute tracking, inconsistent analytical results and limited operational visibility.

The solution implements Medallion Architecture, consisting of Bronze, Silver and Gold layers, to progressively transform raw operational data into reliable, business-ready analytical datasets.

Azure Data Factory handles data ingestion and workflow orchestration, Azure Data Lake Storage Gen2 provides centralized storage, and Azure Databricks performs distributed data transformations using PySpark and Delta Lake.

The project also incorporates watermark-based incremental loading, data quality validation, quarantine management, Slowly Changing Dimensions, automated scheduling, audit logging, failure notifications and end-to-end data reconciliation.

---

## 2. Business Background

Retail organizations generate transactional data through everyday business activities such as customer purchases, product management and store operations.

This data contains valuable information that can help organizations understand:

- Overall sales performance.
- Daily revenue trends.
- Customer purchasing activity.
- Product sales performance.
- Geographic sales distribution.
- Transaction quality.
- Changes in customer information.

Operational databases are primarily designed to support transactional workloads. Performing analytical processing directly on these databases can introduce additional workload and operational complexity.

A centralized analytical data platform separates data processing and reporting requirements from transactional operations while providing standardized and validated datasets.

---

## 3. Business Problem Statement

The retail organization requires a centralized data engineering platform capable of converting operational data into reliable analytical information.

The following business and technical challenges must be addressed.

### 3.1 Data Silos

Customer, product, store and transaction information is maintained in separate operational tables.

These datasets must be integrated to provide meaningful analytical insights.

### 3.2 Repeated Data Extraction

Extracting the complete transaction dataset during every execution results in unnecessary data movement and processing.

The platform must support incremental extraction of newly inserted and modified transactions.

### 3.3 Data Quality Issues

Operational data may contain:

- Invalid customer references.
- Invalid product references.
- Negative or zero order quantities.
- Duplicate transaction versions.
- Inconsistent customer attributes.
- Missing values.

Invalid records must not affect business reporting.

### 3.4 Historical Data Tracking

Customer information, such as city and name, may change over time.

The platform must retain historical customer attribute versions while identifying the current record.

### 3.5 Inconsistent Business Metrics

Duplicate records, invalid transactions and incorrect dimension joins may produce inaccurate revenue and order counts.

Business metrics must be calculated using standardized rules and validated through reconciliation.

### 3.6 Limited Operational Visibility

Without centralized logging and monitoring, pipeline failures may remain unnoticed.

The platform must provide execution logs, failure details and automated notifications.

### 3.7 Manual Processing

Manual pipeline execution introduces operational dependency and inconsistency.

The platform must support scheduled and parameterized execution.

---

## 4. Business Objectives

| Objective ID | Business Objective |
|---|---|
| BO-01 | Establish a centralized retail analytical data platform. |
| BO-02 | Reduce repeated extraction of unchanged transaction data. |
| BO-03 | Improve the reliability and consistency of analytical datasets. |
| BO-04 | Prevent invalid transactions from affecting business metrics. |
| BO-05 | Preserve raw transaction history for traceability. |
| BO-06 | Maintain historical customer attribute changes. |
| BO-07 | Provide standardized sales and revenue metrics. |
| BO-08 | Automate recurring data processing workflows. |
| BO-09 | Improve operational visibility through logging and monitoring. |
| BO-10 | Support controlled pipeline execution and failure recovery. |
| BO-11 | Validate consistency between source and analytical datasets. |
| BO-12 | Establish a modular foundation for future data engineering enhancements. |

---

## 5. Business Stakeholders

The following stakeholder roles represent the intended consumers and operators of the proposed solution.

| Stakeholder | Responsibility |
|---|---|
| Business Management | Monitor overall business performance and revenue. |
| Sales Team | Analyze sales activity and geographic performance. |
| Business Analysts | Consume validated analytical datasets. |
| Data Engineers | Develop and maintain ingestion and transformation pipelines. |
| Data Quality Team | Monitor invalid records and data consistency. |
| Cloud Administrators | Manage Azure infrastructure and access permissions. |
| Operations Team | Monitor pipeline execution and investigate failures. |

These are representative stakeholder roles for the learning project rather than actual organizational assignments.

---

## 6. Project Scope

### 6.1 In Scope

The project includes:

- Azure SQL Database as the operational source.
- Full snapshot ingestion of dimension tables.
- Incremental ingestion of order transactions.
- Watermark-based extraction.
- Date-partitioned Bronze storage.
- Medallion Architecture.
- PySpark-based data transformations.
- Data cleaning and standardization.
- Transaction deduplication.
- Referential integrity validation.
- Invalid transaction quarantine.
- Delta Lake storage.
- SCD Type 1 implementation.
- SCD Type 2 implementation.
- Fact and dimension modeling.
- Daily sales aggregation.
- City-level revenue analysis.
- Automated pipeline orchestration.
- Scheduled pipeline execution.
- Parameterized ingestion dates.
- SQL-based audit logging.
- Azure Monitor failure notifications.
- Retry and failure handling.
- End-to-end data reconciliation.
- Technical documentation.

### 6.2 Out of Scope

The current implementation does not include:

- Real-time streaming ingestion.
- Kafka or Azure Event Hubs integration.
- Change Data Capture-based extraction.
- Power BI dashboard development.
- Machine learning or predictive analytics.
- True historical backfill processing.
- Automatic source deletion propagation.
- Historical transaction-time product pricing.
- Historical transaction-time customer city attribution.
- Enterprise disaster recovery infrastructure.
- Automated CI/CD deployment.
- Large-scale performance benchmarking.
- Enterprise-wide data governance implementation.

These capabilities may be considered future enhancements.

---

## 7. Source System Requirements

Azure SQL Database acts as the operational source system.

### 7.1 Source Tables

| Table Name | Description | Ingestion Strategy |
|---|---|---|
| retail.customers | Customer information and attributes | Full snapshot |
| retail.products | Product information, category and price | Full snapshot |
| retail.stores | Store reference information | Full snapshot |
| retail.orders | Retail order transactions | Incremental |

Store information is ingested into the Bronze layer but is not currently incorporated into the final Gold analytical model.

### 7.2 Customer Data

The customer dataset contains:

| Column | Description |
|---|---|
| customer_id | Unique customer identifier |
| name | Customer name |
| city | Customer location |
| modified_date | Customer modification timestamp |

### 7.3 Product Data

The product dataset contains:

| Column | Description |
|---|---|
| product_id | Unique product identifier |
| name | Product name |
| category | Product category |
| price | Current product unit price |

### 7.4 Order Data

The order dataset contains:

| Column | Description |
|---|---|
| order_id | Unique order identifier |
| customer_id | Associated customer identifier |
| product_id | Associated product identifier |
| quantity | Number of purchased units |
| order_date | Business transaction date |
| modified_date | Transaction modification timestamp |

### 7.5 Operational Metadata Tables

| Table | Purpose |
|---|---|
| dbo.watermark | Stores the last successfully processed extraction boundary. |
| dbo.pipeline_log | Stores pipeline execution and failure information. |

---

## 8. Proposed Solution

The proposed solution implements a cloud-based lakehouse using Microsoft Azure services.

### 8.1 Source Layer

Azure SQL Database stores operational retail data and pipeline metadata.

### 8.2 Ingestion Layer

Azure Data Factory extracts source data using parameterized datasets and reusable pipelines.

Dimension tables are extracted using full snapshots, while order transactions are extracted incrementally.

### 8.3 Bronze Layer

The Bronze layer stores raw source data in Apache Parquet format.

Data is organized into ingestion-date partitions to support traceability and processing.

Raw transaction versions are retained rather than overwritten during incremental ingestion.

### 8.4 Silver Layer

The Silver layer performs:

- Data cleaning.
- Customer attribute standardization.
- Deduplication.
- Latest transaction version selection.
- Referential integrity checks.
- Quantity validation.
- Invalid record quarantine.

Validated datasets are stored in Delta Lake format.

### 8.5 Gold Layer

The Gold layer provides business-ready analytical datasets, including:

- Customer dimension.
- Product dimension.
- Order fact dataset.
- Daily sales by city.

Delta Lake operations are used to maintain dimensional and fact datasets.

### 8.6 Orchestration Layer

Azure Data Factory coordinates ingestion, transformation, validation and logging activities.

### 8.7 Security Layer

Azure Key Vault, managed identities and Databricks storage access configurations support secure access to cloud resources.

### 8.8 Monitoring Layer

Azure Monitor and SQL audit logging provide operational visibility and pipeline failure notifications.

---

## 9. Functional Requirements

### 9.1 Data Ingestion Requirements

| Requirement ID | Requirement | Priority |
|---|---|---|
| FR-01 | The system shall extract data from Azure SQL Database. | High |
| FR-02 | The system shall support full snapshot ingestion for dimension tables. | High |
| FR-03 | The system shall support incremental ingestion for order transactions. | High |
| FR-04 | The system shall use modified_date for incremental extraction. | High |
| FR-05 | The system shall maintain a persistent extraction watermark. | High |
| FR-06 | The watermark shall be updated after successful order ingestion. | High |
| FR-07 | The system shall store raw data in Parquet format. | High |
| FR-08 | The system shall organize Bronze data using ingestion-date partitions. | High |
| FR-09 | The system shall support parameterized ingestion pipelines. | High |
| FR-10 | The system shall retain raw order versions. | High |

### 9.2 Data Transformation Requirements

| Requirement ID | Requirement | Priority |
|---|---|---|
| FR-11 | The system shall process Bronze datasets using PySpark. | High |
| FR-12 | The system shall standardize customer name and city attributes. | Medium |
| FR-13 | The system shall deduplicate customer records. | High |
| FR-14 | The system shall deduplicate product records. | High |
| FR-15 | The system shall select the latest order version using modification timestamps. | High |
| FR-16 | The system shall store transformed datasets in Delta Lake format. | High |
| FR-17 | The system shall maintain separate Bronze, Silver and Gold layers. | High |

### 9.3 Data Quality Requirements

| Requirement ID | Requirement | Priority |
|---|---|---|
| FR-18 | The system shall validate customer references. | High |
| FR-19 | The system shall validate product references. | High |
| FR-20 | The system shall reject null, zero and negative order quantities. | High |
| FR-21 | The system shall quarantine invalid transactions. | High |
| FR-22 | Quarantined transactions shall contain rejection information. | High |
| FR-23 | Invalid transactions shall be excluded from Gold analytical datasets. | High |
| FR-24 | The system shall reconcile valid and invalid transaction counts. | High |
| FR-25 | The system shall validate Gold revenue and order counts. | High |

### 9.4 Dimensional Modeling Requirements

| Requirement ID | Requirement | Priority |
|---|---|---|
| FR-26 | The system shall maintain a product dimension. | High |
| FR-27 | The system shall implement SCD Type 1 for product attributes. | High |
| FR-28 | The system shall maintain a customer dimension. | High |
| FR-29 | The system shall implement SCD Type 2 for customer attributes. | High |
| FR-30 | Historical customer versions shall be retained. | High |
| FR-31 | Customer versions shall include start_date, end_date and is_current attributes. | High |
| FR-32 | Each customer shall have only one current dimension record. | High |
| FR-33 | The system shall maintain an order fact dataset. | High |
| FR-34 | The fact dataset shall contain one record per valid order identifier. | High |

### 9.5 Analytical Requirements

| Requirement ID | Requirement | Priority |
|---|---|---|
| FR-35 | The system shall calculate order revenue. | High |
| FR-36 | The system shall calculate total valid orders. | High |
| FR-37 | The system shall calculate total items sold. | High |
| FR-38 | The system shall calculate daily sales revenue. | High |
| FR-39 | The system shall calculate city-level sales revenue. | High |
| FR-40 | The system shall prevent revenue duplication caused by historical customer records. | High |
| FR-41 | The system shall reconcile fact revenue with aggregated revenue. | High |

### 9.6 Orchestration Requirements

| Requirement ID | Requirement | Priority |
|---|---|---|
| FR-42 | The system shall provide a centralized master pipeline. | High |
| FR-43 | The system shall execute dimension ingestion before downstream transformations. | High |
| FR-44 | The system shall execute order ingestion before Silver processing. | High |
| FR-45 | The system shall execute Gold processing after successful Silver validation. | High |
| FR-46 | The system shall capture Databricks execution outputs. | High |
| FR-47 | The system shall support automatic execution-date resolution. | High |
| FR-48 | The system shall support manually supplied ingestion dates. | Medium |
| FR-49 | The system shall support scheduled execution. | High |
| FR-50 | The system shall prevent overlapping master pipeline executions through concurrency control. | High |

### 9.7 Monitoring and Recovery Requirements

| Requirement ID | Requirement | Priority |
|---|---|---|
| FR-51 | The system shall record successful pipeline executions. | High |
| FR-52 | The system shall record configured pipeline failure events. | High |
| FR-53 | Audit records shall include execution identifiers and timestamps. | High |
| FR-54 | Failure records shall include activity and error information. | High |
| FR-55 | The system shall support retry mechanisms. | High |
| FR-56 | The system shall generate email notifications for pipeline failures. | High |
| FR-57 | The system shall support recovery after transformation failures. | High |
| FR-58 | Recovery executions shall avoid duplicate business records. | High |

---

## 10. Business Rules

### BR-01 — Customer Referential Integrity

Every valid order must reference an existing customer.

Orders containing unknown customer identifiers must be quarantined.

### BR-02 — Product Referential Integrity

Every valid order must reference an existing product.

Orders containing unknown product identifiers must be quarantined.

### BR-03 — Quantity Validation

Order quantity must be greater than zero.

Null, zero and negative quantities are invalid.

### BR-04 — Latest Order Version

When multiple records exist for the same order identifier, the record with the latest modified_date shall be selected for Silver processing.

### BR-05 — Customer Standardization

Customer names and city attributes shall be trimmed and standardized using consistent capitalization.

### BR-06 — Customer Deduplication

When multiple customer records exist within the selected snapshot, the record with the latest modification timestamp shall be selected.

### BR-07 — Product Deduplication

The Silver product dataset shall contain one record per product identifier.

Deterministic selection between multiple product versions within the same snapshot remains a future improvement.

### BR-08 — Revenue Calculation

Order Revenue = Order Quantity × Product Unit Price

Only valid transactions shall contribute to revenue calculations.

The current implementation uses the latest available product price.

### BR-09 — Product Attribute Updates

Product attribute changes shall be maintained using SCD Type 1.

Existing product attributes are overwritten without preserving historical versions.

### BR-10 — Customer Attribute History

Changes to tracked customer attributes shall be maintained using SCD Type 2.

When a change is detected:

- The previous customer version is marked inactive.
- The previous version receives an end date.
- A new customer version is created.
- The new version is marked as current.

### BR-11 — Current Customer Uniqueness

Each customer identifier shall have exactly one current dimension record.

### BR-12 — City-Level Revenue Attribution

City-level revenue shall be calculated using current customer city information.

Historical customer dimension records shall not participate in the current-city sales aggregation.

### BR-13 — Fact Grain

The order fact dataset shall contain one record per valid order identifier.

### BR-14 — Aggregate Grain

The daily sales dataset shall contain one record per combination of order date and current customer city.

### BR-15 — Watermark Extraction

Incremental order extraction shall use the following logical condition:

modified_date > previous_watermark

AND

modified_date <= new_watermark

The watermark shall advance after successful order ingestion.

### BR-16 — Quarantine Management

Invalid transactions shall be retained in a separate Silver quarantine dataset along with rejection information and a quarantine timestamp.

### BR-17 — Revenue Reconciliation

The total revenue calculated from the Gold fact dataset must equal the total revenue calculated from the Gold daily sales dataset.

### BR-18 — Order Count Reconciliation

The total number of valid fact orders must equal the sum of order counts in the daily sales aggregation.

### BR-19 — Parameterized Execution

The system shall accept a manually supplied ingestion date or automatically resolve the current UTC date.

The supplied date controls ingestion partition naming and execution metadata. It does not represent a historical source reconstruction date.

### BR-20 — Failure Handling

Configured critical activity failures shall trigger retry and failure-handling mechanisms.

Downstream dependent transformations shall not execute when prerequisite activities fail.

---

## 11. Key Performance Indicators

### 11.1 Total Revenue

Definition: Total monetary value of valid retail orders.

Calculation: SUM(order amount)

### 11.2 Total Orders

Definition: Total number of valid order identifiers.

Calculation: COUNT(order_id) from the deduplicated fact dataset.

### 11.3 Total Items Sold

Definition: Total quantity of products sold through valid transactions.

Calculation: SUM(quantity)

### 11.4 Daily Revenue

Definition: Revenue generated on each business transaction date.

Calculation: SUM(order amount), grouped by order_date.

### 11.5 City-Level Revenue

Definition: Revenue associated with each current customer city.

Calculation: SUM(order amount), grouped by current customer city.

### 11.6 Daily Order Count

Definition: Number of valid orders associated with each transaction date and city.

### 11.7 Daily Items Sold

Definition: Total quantity sold for each transaction date and city.

### 11.8 Quarantined Orders

Definition: Number of latest order records rejected by data quality rules.

Calculation: COUNT(order_id) from the quarantine dataset.

### 11.9 Data Quality Rate

Definition: Percentage of distinct source orders that satisfy the implemented business validation rules.

Calculation:

Data Quality Rate = (Valid Orders / Total Distinct Orders) × 100

### 11.10 Revenue Reconciliation Difference

Definition: Difference between fact revenue and aggregated revenue.

Calculation:

Revenue Difference = Fact Revenue − Aggregated Revenue

Expected value: 0

---

## 12. Non-Functional Requirements

| Requirement ID | Category | Requirement |
|---|---|---|
| NFR-01 | Scalability | The solution shall use distributed data processing capabilities. |
| NFR-02 | Reliability | Critical workflows shall support retry mechanisms. |
| NFR-03 | Data Integrity | Analytical datasets shall be validated using reconciliation checks. |
| NFR-04 | Security | Sensitive credentials shall not be hardcoded into notebooks or pipeline configurations. |
| NFR-05 | Security | Managed identities shall be used where supported. |
| NFR-06 | Security | Azure Key Vault shall support secret management. |
| NFR-07 | Maintainability | Pipelines shall be modular and reusable. |
| NFR-08 | Reusability | Ingestion components shall support parameterization. |
| NFR-09 | Observability | Execution status and error information shall be available through monitoring and audit logs. |
| NFR-10 | Automation | The system shall support scheduled execution. |
| NFR-11 | Recoverability | Failed transformations shall support controlled re-execution. |
| NFR-12 | Idempotency | Reprocessing unchanged source data shall not duplicate business records. |
| NFR-13 | Traceability | Raw transaction versions shall be retained in Bronze. |
| NFR-14 | Cost Efficiency | Incremental extraction shall reduce unnecessary transaction data movement. |
| NFR-15 | Documentation | Architecture, business rules, transformations and testing shall be documented. |

These requirements describe the intended solution characteristics. Enterprise-scale performance, availability and cost guarantees have not been independently benchmarked.

---

## 13. Data Storage Requirements

| Layer | Storage Format | Purpose |
|---|---|---|
| Source | Azure SQL relational tables | Operational data |
| Bronze | Apache Parquet | Raw data and transaction versions |
| Silver | Delta Lake | Cleaned and validated datasets |
| Gold | Delta Lake | Business-ready analytical datasets |
| Quarantine | Delta Lake | Invalid transactions |
| Metadata | Azure SQL relational tables | Watermarks and audit logs |

### 13.1 Bronze Partitioning

Bronze datasets shall be organized using ingestion-date partitions.

Example:

`retail/orders/ingest_date=2026-12-19/`

### 13.2 Silver Storage

Silver datasets include:

- customers
- products
- orders
- quarantine_orders

### 13.3 Gold Storage

Gold datasets include:

- Customer dimension
- Product dimension
- fact_orders
- daily_sales_by_city

---

## 14. Analytical Data Model Requirements

### 14.1 Customer Dimension

Purpose: Maintain current and historical customer attributes.

Key attributes:

- customer_id
- name
- city
- start_date
- end_date
- is_current

SCD strategy: Type 2.

### 14.2 Product Dimension

Purpose: Maintain current product information.

Key attributes:

- product_id
- name
- category
- price

SCD strategy: Type 1.

### 14.3 Order Fact

Purpose: Store validated retail transaction information.

Key attributes:

- order_id
- customer_id
- product_id
- quantity
- amount
- order_date
- modified_date

Grain: One record per valid order identifier.

### 14.4 Daily Sales by City

Purpose: Provide summarized sales information for analytical consumption.

Key attributes:

- order_date
- city
- Daily_Revenue
- Total_Daily_Orders
- Total_Item_Sold

Grain: One record per order date and current customer city.

---

## 15. Pipeline Execution Requirements

### 15.1 Execution Modes

| Mode | Description |
|---|---|
| Scheduled Execution | Automated execution through an ADF schedule trigger. |
| Manual Execution | On-demand execution using ADF. |
| Automatic Date Resolution | Execution with pRunDate set to AUTO. |
| Parameterized Execution | Execution using a manually supplied ingestion date. |
| Recovery Execution | Controlled re-execution following a failure. |

### 15.2 Logical Execution Sequence

1. Resolve the execution date.
2. Execute dimension ingestion.
3. Execute incremental order ingestion.
4. Execute Silver transformation.
5. Retrieve Silver execution output.
6. Validate Silver results.
7. Execute Gold transformation.
8. Retrieve Gold execution output.
9. Capture Gold business metrics.
10. Record successful pipeline execution.

Configured failure branches handle critical activity failures.

### 15.3 Scheduling

The solution supports daily scheduled batch processing using Azure Data Factory triggers.

The master pipeline uses concurrency control to prevent overlapping executions.

---

## 16. Monitoring and Audit Requirements

### 16.1 Audit Information

Each logged pipeline execution shall capture the following information:

| Attribute | Description |
|---|---|
| log_id | Unique audit record identifier |
| pipeline_name | Executed pipeline name |
| run_id | Pipeline execution identifier |
| status | Execution status |
| rows_processed | Number of processed records reported by the workflow |
| message | Execution metrics or failure details |
| logged_at | Audit record timestamp |

### 16.2 Success Logging

Successful execution messages shall include relevant information such as:

- Execution date.
- Valid order count.
- Quarantined order count.
- Gold fact count.
- Gold sales count.
- Total revenue.

### 16.3 Failure Logging

Configured failure branches shall capture:

- Pipeline name.
- Pipeline run identifier.
- Failed activity.
- Error message.
- Databricks execution information, when available.
- Failure timestamp.

### 16.4 Failure Notifications

Azure Monitor shall detect failed ADF pipeline runs and generate email notifications through an Azure Monitor Action Group.

### 16.5 Failure Recovery

After identifying and resolving a failure, the affected processing workflow shall support controlled re-execution.

Recovery must preserve valid business records and prevent duplicate analytical results.

---

## 17. Technology Stack

| Technology | Purpose |
|---|---|
| Microsoft Azure | Cloud infrastructure |
| Azure SQL Database | Operational source and metadata storage |
| Azure Data Factory | Data ingestion and orchestration |
| Azure Data Lake Storage Gen2 | Centralized lakehouse storage |
| Azure Databricks | Distributed data processing |
| Databricks Serverless Compute | Notebook and job execution |
| PySpark | Data transformation and validation |
| Apache Spark | Distributed processing engine |
| Apache Parquet | Bronze storage format |
| Delta Lake | Silver and Gold storage format |
| Azure Key Vault | Secret management |
| Azure Managed Identity | Secure Azure resource authentication |
| Unity Catalog | Databricks storage access governance |
| Azure Monitor | Operational monitoring |
| Azure Monitor Action Groups | Failure notifications |
| SQL | Source extraction and reconciliation |
| Git | Source code version control |
| GitHub | Planned project repository and portfolio documentation |
| Visual Studio Code | Local documentation and code management |

---

## 18. Assumptions

- Source tables are accessible during ingestion.
- Order identifiers uniquely identify source transactions.
- Customer identifiers uniquely identify source customers.
- Product identifiers uniquely identify source products.
- Source modification timestamps are populated for incremental order extraction.
- Relevant order updates modify the modified_date column.
- Product prices represent the current available unit price.
- Customer city represents the current known customer location.
- The source dataset is synthetic and intended for learning and validation.
- Scheduled batch processing is sufficient for the current use case.
- Azure services and required permissions are available during execution.

---

## 19. Constraints

- The project operates within a limited Azure learning environment and cloud budget.
- Processing is batch-oriented rather than real-time.
- The solution uses Databricks Serverless Compute.
- Dimension ingestion uses full snapshots.
- Incremental order ingestion depends on source modification timestamps.
- Historical transaction-time product prices are not available.
- Historical customer effective dates represent processing-time changes.
- Source deletion propagation is not implemented.
- Enterprise-scale load testing has not been performed.
- The project does not provide production availability or recovery-time guarantees.

---

## 20. Risks and Mitigation

| Risk | Potential Impact | Mitigation or Proposed Improvement |
|---|---|---|
| Invalid source records | Incorrect business metrics | Silver validation and quarantine |
| Duplicate transaction versions | Duplicate analytical records | Window-based deduplication |
| SCD Type 2 join fan-out | Inflated revenue and order counts | Join only current customer records for current-city reporting |
| Incorrect ingestion path | Missing downstream records | Parameterized paths and Bronze reconciliation |
| Multiple dimension snapshots | Outdated attributes selected | Timestamp-based deterministic selection where available |
| Watermark precision discrepancy | Potential missed incremental records | Preserve source timestamp precision and reconcile boundaries |
| Databricks execution failure | Interrupted processing | Retry, logging and controlled recovery |
| Incorrect audit parameter mapping | Misclassified failure records | Standardized parameter mapping |
| Credential exposure | Unauthorized access | Key Vault, managed identities and repository sanitization |
| Overlapping executions | Inconsistent processing | Master pipeline concurrency control |
| Current product price changes | Historical revenue changes | Future transaction-time price capture |
| Source record deletion | Stale analytical records | Future deletion propagation mechanism |
| Excessive cloud consumption | Increased operational cost | Controlled execution and incremental extraction |

---

## 21. Acceptance Criteria

| Criteria ID | Acceptance Criteria |
|---|---|
| AC-01 | Source data is successfully ingested into Bronze. |
| AC-02 | Newly inserted orders are processed incrementally. |
| AC-03 | Updated orders are reflected in downstream datasets. |
| AC-04 | Raw transaction versions are retained. |
| AC-05 | Repeated execution does not duplicate business records. |
| AC-06 | Invalid orders are quarantined. |
| AC-07 | Quarantined orders are excluded from analytical datasets. |
| AC-08 | Product attribute updates are reflected through SCD Type 1. |
| AC-09 | Customer attribute changes create historical SCD Type 2 records. |
| AC-10 | Each customer has exactly one current dimension record. |
| AC-11 | Fact order identifiers remain unique. |
| AC-12 | Gold revenue matches valid source revenue under the implemented pricing rules. |
| AC-13 | Fact revenue matches aggregated sales revenue. |
| AC-14 | Fact order counts match aggregated order counts. |
| AC-15 | The master pipeline supports scheduled execution. |
| AC-16 | Manually supplied ingestion dates are accepted. |
| AC-17 | Successful pipeline executions are logged. |
| AC-18 | Configured pipeline failures are logged. |
| AC-19 | Pipeline failure notifications are generated. |
| AC-20 | Failed transformations support successful recovery execution. |

---

## 22. Final Validation Results

The following results were obtained after completing functional testing using the synthetic retail dataset.

### 22.1 Source and Lakehouse Reconciliation

| Metric | Final Result |
|---|---:|
| Source customers | 5 |
| Source products | 5 |
| Source orders | 12 |
| Bronze order records | 13 |
| Distinct Bronze orders | 12 |
| Silver customers | 5 |
| Silver products | 5 |
| Silver valid orders | 10 |
| Silver quarantined orders | 2 |
| Gold fact orders | 10 |
| Gold customer dimension records | 6 |
| Current customer records | 5 |
| Historical customer records | 1 |
| Gold product dimension records | 5 |
| Gold daily sales records | 10 |
| Total items sold | 25 |
| Total revenue | 2386.00 |
| Revenue reconciliation difference | 0.00 |
| Data quality rate | 83.33% |

### 22.2 City-Level Revenue Reconciliation

| City | Total Orders | Total Items | Revenue |
|---|---:|---:|---:|
| Pune | 2 | 5 | 790.00 |
| Jaipur | 2 | 4 | 730.00 |
| Noida | 2 | 8 | 420.00 |
| Gurgaon | 3 | 6 | 330.00 |
| Mumbai | 1 | 2 | 116.00 |
| **Total** | **10** | **25** | **2386.00** |

### 22.3 Quarantined Transactions

| Order ID | Rejection Reason |
|---|---|
| 9 | Unknown customer reference and invalid quantity |
| 12 | Negative order quantity |

### 22.4 Functional Testing Summary

| Test Scenario | Result |
|---|---|
| Baseline validation | Passed |
| Business-level idempotency | Passed |
| Incremental order insertion | Passed |
| Incremental order update | Passed with watermark precision limitation |
| SCD Type 1 | Passed |
| SCD Type 2 | Passed |
| Data quality and quarantine | Passed |
| Failure detection | Passed |
| Failure recovery | Passed |
| Email failure notification | Passed |
| Parameterized execution | Passed |
| Source-to-Gold reconciliation | Passed |
| Corrected Gold failure logging branch | Configuration corrected; retesting deferred |

---

## 23. Expected Business Benefits

The implemented solution is expected to provide the following benefits.

### 23.1 Improved Data Reliability

Standardized transformation and validation rules provide consistent analytical datasets.

### 23.2 Reduced Unnecessary Data Movement

Incremental order ingestion reduces repeated extraction of unchanged transactions.

### 23.3 Improved Data Quality Visibility

Invalid records are isolated in a dedicated quarantine dataset.

### 23.4 Historical Customer Tracking

SCD Type 2 enables the retention of historical customer attribute changes.

### 23.5 Consistent Business Metrics

Validated fact and aggregation datasets provide consistent revenue, order and quantity calculations.

### 23.6 Operational Automation

Scheduled workflows reduce dependency on manual pipeline execution.

### 23.7 Improved Operational Visibility

Audit logging and failure notifications support troubleshooting and recovery.

### 23.8 Extensibility

Modular pipelines and layered storage provide a foundation for future enhancements.

These benefits represent expected outcomes of the implemented design rather than measured enterprise performance improvements.

---

## 24. Known Limitations

The current implementation contains the following documented limitations:

1. A watermark timestamp precision discrepancy was observed during incremental update testing.
2. Product deduplication requires deterministic version selection when multiple snapshots exist within the same ingestion partition.
3. Historical incorrectly named Bronze directories require complete reconciliation.
4. Corrected Gold failure logging parameters have not been independently retested.
5. Failure logging coverage is not comprehensive across every possible activity failure.
6. Parameterized execution does not provide true historical backfilling.
7. Historical revenue is calculated using the latest product price.
8. City-level revenue uses current customer attributes.
9. SCD Type 2 effective dates represent processing dates rather than historical business-effective timestamps.
10. The customer dimension does not currently use surrogate keys for historical fact attribution.
11. Source deletion propagation is not implemented.
12. Previously valid orders that subsequently become invalid require additional Gold fact removal handling.
13. Silver processing currently performs full dataset transformations.
14. No-change ingestion executions may create empty Parquet files.
15. Enterprise-scale performance and disaster recovery testing have not been performed.

These limitations do not invalidate the demonstrated functional results but identify areas requiring improvement before production deployment.

---

## 25. Future Enhancements

Potential future improvements include:

- Precision-safe watermark handling.
- Deterministic dimension snapshot selection.
- Change Data Capture-based ingestion.
- Incremental Silver transformations.
- Source deletion propagation.
- Gold fact invalidation handling.
- Customer dimension surrogate keys.
- Historical transaction-time dimension joins.
- Transaction-time product pricing.
- Dedicated historical backfill pipelines.
- Enhanced data quality rejection classification.
- Comprehensive failure logging.
- Automated schema validation.
- Delta Lake optimization and maintenance.
- Power BI dashboard integration.
- CI/CD automation using GitHub Actions or Azure DevOps.
- Infrastructure as Code using Terraform or Bicep.
- Enhanced governance and data lineage.
- Cloud cost monitoring.
- Performance and scalability testing.

---

## 26. Project Deliverables

| Deliverable | Description |
|---|---|
| Business Requirements Document | Business objectives, scope and requirements |
| Architecture Diagram | End-to-end system and data flow |
| Data Model | Source schema and analytical model |
| Azure Infrastructure Documentation | Cloud resource configuration |
| SQL Scripts | Source tables, sample data and metadata procedures |
| ADF Pipelines | Ingestion and orchestration workflows |
| ADF Datasets | Parameterized source and sink definitions |
| Databricks Notebooks | Silver and Gold transformations |
| Validation Notebook | Automated data reconciliation checks |
| Monitoring Documentation | Logging, alerts and recovery configuration |
| Testing Report | Functional testing evidence |
| Known Limitations Document | Technical constraints and deferred improvements |
| Design Decisions Document | Architectural decisions and trade-offs |
| GitHub README | Professional project overview |
| Screenshots | Implementation and validation evidence |

---

## 27. Conclusion

The Retail Orders Lakehouse demonstrates the design and implementation of an end-to-end cloud data engineering solution using Microsoft Azure.

The project integrates operational data ingestion, watermark-based incremental processing, Medallion Architecture, PySpark transformations, Delta Lake, Slowly Changing Dimensions, data quality validation, automated orchestration and operational monitoring.

Functional testing demonstrated successful incremental processing, customer history tracking, product attribute updates, invalid transaction quarantine, pipeline failure recovery and source-to-Gold reconciliation.

The final validated analytical dataset contains 10 valid orders, 25 items sold and total revenue of 2386.00, with no revenue reconciliation difference.

The solution provides a functional, production-oriented learning foundation that can be extended with additional reliability, scalability, governance and automation capabilities.

---

**End of Business Requirements Document**