# Retail Orders Lakehouse — Azure Infrastructure

## 1. Document Information

| Attribute | Details |
|---|---|
| Project | Retail Orders Lakehouse |
| Document | Azure Infrastructure |
| Version | 1.0 |
| Cloud Provider | Microsoft Azure |
| Subscription | Azure for Students |
| Deployment Method | Manual resource provisioning |
| Environment | Development and Learning |
| Last Updated | December 19, 2026 |

---

## 2. Infrastructure Overview

The Retail Orders Lakehouse uses Microsoft Azure managed services to implement a batch-oriented cloud data engineering solution.

The infrastructure supports:

- Operational relational data storage.
- Full and incremental data ingestion.
- Distributed data processing.
- Medallion Architecture.
- Governed storage access.
- Secure credential management.
- Automated pipeline orchestration.
- Execution monitoring and failure notifications.

The infrastructure separates storage, compute, orchestration, security and monitoring responsibilities.

## 3. Infrastructure Architecture

![Azure Infrastructure Architecture](../architecture/architecture_diagram.png)

[Editable Architecture Diagram](../architecture/architecture_diagram.drawio)

## 4. Azure Resource Inventory

| Azure Service | Resource Name | Responsibility |
|---|---|---|
| Resource Group | rg-retail-project | Resource organization |
| Azure SQL Server | sql-retail-project | Logical SQL server |
| Azure SQL Database | sql-db-retail-project | Source and metadata database |
| Storage Account | stretailproject | Lakehouse storage |
| Azure Data Factory | adf-retail-project-vs | Ingestion and orchestration |
| Azure Databricks | Project workspace | Distributed transformations |
| Databricks Access Connector | ac-retail-databricks | Managed storage authentication |
| Azure Key Vault | Project Key Vault | Secret management |
| Azure Monitor Alert | retail-fail-alert | Pipeline failure detection |
| Action Group | ag-retail-pipeline-alerts | Email notifications |

Resource identifiers, subscription identifiers, credentials and access tokens are not included in this document.

## 5. Azure Subscription

The project was developed using an Azure for Students subscription.

The subscription provides access to Azure cloud services within the applicable credit and service limits.

### Infrastructure Considerations

- Available subscription credits.
- Regional resource availability.
- Compute availability.
- Storage consumption.
- Database operating costs.
- Pipeline execution costs.

The project is designed as a functional learning environment rather than an enterprise production deployment.

## 6. Resource Group

### Configuration

| Property | Value |
|---|---|
| Resource Group Name | rg-retail-project |
| Purpose | Logical organization of project resources |
| Environment | Development |

The resource group provides a centralized management boundary for project infrastructure.

### Responsibilities

- Resource organization.
- Infrastructure visibility.
- Cost tracking.
- Access management.
- Resource lifecycle management.

A resource group's location does not require every contained resource to use the same Azure region.

## 7. Azure SQL Database

### 7.1 Configuration

| Property | Value |
|---|---|
| Logical Server | sql-retail-project |
| Database | sql-db-retail-project |
| Region | Central India |
| Database Type | Azure SQL Database |
| Role | Operational source and metadata storage |

### 7.2 Business Schemas

The retail schema contains operational source tables.

```text
retail
├── customers
├── products
├── stores
└── orders
```

### 7.3 Metadata Objects

```text
dbo
├── watermark
├── pipeline_log
├── usp_update_watermark
└── usp_log_run
```

### 7.4 Database Responsibilities

- Store customer and product master data.
- Store retail transactions.
- Store reference data.
- Maintain incremental extraction boundaries.
- Capture pipeline execution audit records.

### 7.5 Connectivity

Azure Data Factory connects to Azure SQL Database through a configured linked service.

The connection supports source extraction and stored procedure execution.

The exact authentication configuration, firewall rules and database service tier should be recorded from the deployed resource before reproducing the infrastructure.

## 8. Azure Data Lake Storage Gen2

### 8.1 Configuration

| Property | Value |
|---|---|
| Storage Account | stretailproject |
| Region | East US |
| Storage Architecture | Azure Data Lake Storage Gen2 |
| Hierarchical Namespace | Enabled |
| Purpose | Persistent lakehouse storage |

### 8.2 Storage Containers

| Container | Responsibility |
|---|---|
| bronze | Raw extracted source data |
| silver | Cleaned and validated data |
| gold | Business-ready analytical datasets |

### 8.3 Directory Organization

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

### 8.4 Storage Access Protocol

Databricks accesses ADLS Gen2 using the ABFS secure filesystem protocol.

Example:

```text
abfss://bronze@stretailproject.dfs.core.windows.net/retail/orders/
```

### 8.5 Storage Formats

| Layer | Format |
|---|---|
| Bronze | Apache Parquet |
| Silver | Delta Lake |
| Gold | Delta Lake |
| Quarantine | Delta Lake |

### 8.6 Storage Design Benefits

- Separation of storage and compute.
- Centralized data persistence.
- Directory-based organization.
- Support for distributed processing.
- Retention of raw transaction versions.
- Transactional Delta Lake operations in downstream layers.

## 9. Azure Data Factory

### 9.1 Configuration

| Property | Value |
|---|---|
| Factory Name | adf-retail-project-vs |
| Service | Azure Data Factory |
| Execution Model | Batch orchestration |
| Managed Identity | System-assigned |
| Master Pipeline Concurrency | 1 |

### 9.2 Pipeline Inventory

| Pipeline | Responsibility |
|---|---|
| pl-master | End-to-end workflow orchestration |
| pl-ingest-dims | Full dimension snapshot ingestion |
| pl-ingest-orders | Incremental order ingestion |
| pl-log-failure | Reusable failure logging |

### 9.3 Dataset Inventory

| Dataset | Purpose |
|---|---|
| ds_sql_table | Parameterized SQL source |
| ds_adls_parquet | Parameterized Parquet destination |

### 9.4 Linked Service Responsibilities

| Connection | Purpose |
|---|---|
| Azure SQL Database | Source extraction and metadata operations |
| ADLS Gen2 | Bronze data ingestion |
| Azure Databricks | Databricks job execution |

### 9.5 Integration Responsibilities

Azure Data Factory performs:

- Source connectivity.
- Parameterized extraction.
- Watermark retrieval and updates.
- Parquet file creation.
- Databricks job invocation.
- Key Vault secret retrieval.
- Databricks Jobs API requests.
- Conditional validation.
- SQL audit logging.
- Scheduled execution.

### 9.6 Scheduling

Trigger: tr-retail-daily.

The trigger supports recurring daily execution of the master pipeline.

Manual execution is also supported.

The master pipeline resolves the current UTC date when the run date parameter is set to AUTO.

## 10. Azure Databricks

### 10.1 Compute Configuration

| Property | Value |
|---|---|
| Platform | Azure Databricks |
| Compute Model | Serverless |
| Processing Engine | Apache Spark |
| Programming Language | Python and PySpark |
| Analytical Storage | Delta Lake |
| Governance | Unity Catalog |

### 10.2 Notebook Inventory

| Notebook | Responsibility |
|---|---|
| nb-silver | Data cleaning, deduplication and validation |
| nb-gold | Dimensional modeling, fact processing and aggregation |

### 10.3 Job Inventory

| Job | Task |
|---|---|
| job-retail-silver | silver_transformation |
| job-retail-gold | gold_transformation |

### 10.4 Serverless Compute

The project uses serverless compute instead of manually provisioning and maintaining persistent Spark clusters.

ADF invokes configured Databricks jobs.

The notebooks receive the resolved ingestion date through job parameters.

### 10.5 Processing Capabilities

- Distributed DataFrame processing.
- Window-based deduplication.
- Referential data validation.
- Delta Lake writes.
- Delta MERGE operations.
- Slowly Changing Dimensions.
- Business metric aggregation.
- Data reconciliation.

## 11. Databricks Access Connector

### 11.1 Configuration

| Property | Value |
|---|---|
| Resource Name | ac-retail-databricks |
| Resource Type | Access Connector for Azure Databricks |
| Identity Type | System-assigned managed identity |
| Purpose | Authentication to ADLS Gen2 |

### 11.2 Storage Permission

The Access Connector managed identity is assigned the following Azure role:

Storage Blob Data Contributor.

The role is assigned at the project storage account scope.

This provides the data-plane permissions required for the configured lakehouse storage operations.

### 11.3 Authentication Flow

```text
Azure Databricks
       |
Unity Catalog Storage Credential
       |
Databricks Access Connector
       |
System-assigned Managed Identity
       |
Azure RBAC Authorization
       |
ADLS Gen2
```

This authentication mechanism avoids embedding storage account keys directly in transformation notebooks.

## 12. Unity Catalog

Unity Catalog provides governed access to the project lakehouse storage.

### 12.1 External Locations

| External Location | Storage Layer |
|---|---|
| retail_bronze | Bronze |
| retail_silver | Silver |
| retail_gold | Gold |

### 12.2 Responsibilities

- Manage storage credentials.
- Define authorized external storage locations.
- Control access to cloud storage.
- Support governed Databricks data operations.

### 12.3 Storage Credential

The storage credential uses the Azure Databricks Access Connector managed identity.

The external locations associate governed storage access with the corresponding ADLS paths.

### 12.4 File Discovery

The project uses directory-listing-based file discovery.

Managed file events were not enabled successfully in the current environment because of an authorization issue.

The directory listing approach remains functional for the implemented batch workload.

## 13. Azure Key Vault

### 13.1 Purpose

Azure Key Vault stores the Databricks access token required for authenticated Jobs API requests.

### 13.2 Secret Configuration

| Property | Value |
|---|---|
| Secret Name | databricks-access-token |
| Secret Type | Databricks personal access token |
| Consumer | Azure Data Factory |
| Retrieval Method | Authenticated Web activity |

The actual secret value must never be included in documentation, screenshots or source control.

### 13.3 Secret Retrieval

ADF retrieves the configured secret using the Key Vault REST API.

```text
GET https://<vault-name>.vault.azure.net/secrets/databricks-access-token?api-version=7.4
```

The Web activity authenticates using the ADF system-assigned managed identity.

Authentication resource:

```text
https://vault.azure.net
```

The identity requires permission to retrieve the secret.

### 13.4 Secret Protection

- Avoid hardcoded tokens in pipeline expressions.
- Enable secure output for secret retrieval activities.
- Enable secure input for activities receiving sensitive values.
- Review exported pipeline definitions.
- Rotate or revoke credentials when necessary.

## 14. Identity and Access Management

### 14.1 Identity Inventory

| Identity | Purpose |
|---|---|
| ADF system-assigned managed identity | Key Vault secret retrieval |
| Databricks Access Connector managed identity | ADLS Gen2 authentication |
| Databricks personal access token | Jobs API authentication |

### 14.2 Permission Matrix

| Principal | Target | Required Permission |
|---|---|---|
| ADF managed identity | Azure Key Vault | Secret Get |
| Access Connector managed identity | ADLS Gen2 | Storage Blob Data Contributor |
| Databricks token identity | Databricks workspace | Required job execution and inspection permissions |
| ADF SQL connection identity | Azure SQL Database | Required reads and stored procedure execution |
| ADF storage connection identity | Bronze storage | Required file write permissions |

The exact SQL and ADF storage authentication configurations should be confirmed from their linked services.

### 14.3 Authentication Boundaries

ADF and Databricks use different authentication mechanisms for different responsibilities.

ADF retrieves a Databricks token for authenticated API requests.

Databricks accesses ADLS through Unity Catalog and the Access Connector managed identity.

The Databricks token is not used as an ADLS storage credential.

## 15. Azure Monitor

### 15.1 Alert Configuration

| Property | Value |
|---|---|
| Alert Rule | retail-fail-alert |
| Target Resource | Azure Data Factory |
| Metric | PipelineFailedRuns |
| Condition | Failed pipeline runs greater than zero |
| Severity | 3 |
| Notification Target | ag-retail-pipeline-alerts |

### 15.2 Monitoring Responsibilities

- Detect failed pipeline executions.
- Evaluate the configured metric condition.
- Trigger the associated Action Group.
- Provide operational failure visibility.

The alert monitors ADF pipeline failures rather than directly monitoring every individual Databricks notebook execution.

Databricks failures are surfaced through the orchestration workflow.

## 16. Azure Monitor Action Group

### Configuration

| Property | Value |
|---|---|
| Action Group Name | ag-retail-pipeline-alerts |
| Notification Method | Email |
| Purpose | Pipeline failure notification |

### Notification Flow

```text
ADF Pipeline Failure
        |
Azure Monitor Metric
        |
retail-fail-alert
        |
ag-retail-pipeline-alerts
        |
Email Notification
```

Failure notification delivery was functionally verified during controlled pipeline failure testing.

## 17. Infrastructure Connectivity Matrix

| Source | Destination | Purpose |
|---|---|---|
| ADF | Azure SQL Database | Source extraction |
| ADF | Azure SQL Database | Watermark and audit operations |
| ADF | ADLS Bronze | Raw data ingestion |
| ADF | Databricks | Job execution |
| ADF managed identity | Key Vault | Secret retrieval |
| ADF Web activities | Databricks Jobs API | Notebook output retrieval |
| Databricks | ADLS Bronze | Raw data reads |
| Databricks | ADLS Silver | Validated data reads and writes |
| Databricks | ADLS Gold | Analytical data reads and writes |
| Azure Monitor | ADF metrics | Failure detection |
| Action Group | Email recipient | Failure notification |

## 18. Infrastructure Deployment Dependencies

The following sequence represents a recommended infrastructure reproduction order.

1. Create the Azure resource group.
2. Provision Azure SQL Server and Database.
3. Create source schemas, tables and metadata objects.
4. Provision ADLS Gen2 storage.
5. Create Bronze, Silver and Gold containers.
6. Provision Azure Data Factory.
7. Provision Azure Databricks.
8. Create the Databricks Access Connector.
9. Assign required storage permissions.
10. Configure Unity Catalog storage credentials.
11. Configure external locations.
12. Provision Azure Key Vault.
13. Store the Databricks access token.
14. Configure ADF managed identity permissions.
15. Create ADF linked services and datasets.
16. Deploy Databricks notebooks and jobs.
17. Configure ingestion and master pipelines.
18. Configure the daily trigger.
19. Create Azure Monitor alert rules.
20. Configure the email Action Group.
21. Validate end-to-end connectivity and execution.

This sequence is a deployment reference rather than an automated provisioning script.

## 19. Infrastructure Validation

| Validation | Result |
|---|---|
| Azure SQL source extraction | Passed |
| Dimension snapshot ingestion | Passed |
| Incremental order ingestion | Passed |
| Bronze Parquet creation | Passed |
| Databricks storage access | Passed |
| Silver Delta processing | Passed |
| Gold Delta processing | Passed |
| Key Vault secret retrieval | Passed |
| Databricks Jobs API integration | Passed |
| SQL success audit logging | Passed |
| Configured Silver failure logging | Passed |
| Azure Monitor email notification | Passed |
| Scheduled pipeline execution | Passed |
| End-to-end analytical reconciliation | Passed |

The corrected Gold failure logging configuration requires an additional independent failure-path retest.

These validations represent functional testing in a controlled learning environment.

## 20. Cost Management

The primary potential cost contributors are:

| Service | Cost Consideration |
|---|---|
| Azure SQL Database | Database compute and storage |
| ADLS Gen2 | Stored data and storage transactions |
| Azure Data Factory | Activity execution and data movement |
| Azure Databricks | Serverless compute consumption |
| Azure Key Vault | Secret operations |
| Azure Monitor | Alerting and monitoring usage |

### Cost Management Practices

- Monitor subscription credit consumption.
- Avoid unnecessary pipeline executions.
- Disable scheduled triggers when the project is inactive.
- Review database compute consumption.
- Monitor Databricks job usage.
- Remove unused test resources.
- Configure budgets and cost alerts where available.

Actual infrastructure costs have not been independently calculated or benchmarked.

## 21. Regional Architecture

| Resource | Region |
|---|---|
| Azure SQL Database | Central India |
| ADLS Gen2 | East US |

The current infrastructure includes resources deployed across different Azure regions.

Cross-region deployments may introduce additional network latency and data transfer costs.

For a production deployment, resource co-location should be evaluated based on service availability, compliance requirements, latency and cost.

## 22. Infrastructure Security Considerations

The implemented infrastructure uses managed identities, Azure RBAC, Key Vault and Unity Catalog.

Additional production security controls should include:

- Least-privilege role assignments.
- Private endpoints where appropriate.
- Network isolation.
- Restricted public access.
- Credential rotation.
- Centralized security auditing.
- Environment-specific access controls.
- Periodic permission reviews.
- Automated secret scanning.

The project does not claim that all enterprise network security controls have been implemented.

## 23. Infrastructure Limitations

1. Infrastructure is provisioned manually.
2. Infrastructure as Code is not implemented.
3. Separate development, testing and production environments are not implemented.
4. Enterprise disaster recovery has not been tested.
5. Cross-region resource placement may increase latency and transfer costs.
6. Databricks Jobs API authentication uses a personal access token.
7. Managed file events are not configured successfully.
8. Enterprise network isolation has not been verified.
9. Automated credential rotation is not implemented.
10. Infrastructure cost benchmarking is not completed.
11. Enterprise-scale load testing is not completed.
12. Exact resource SKUs and selected networking configurations require additional documentation.

## 24. Recommended Production Enhancements

- Terraform or Azure Bicep deployment.
- Environment-specific resource groups.
- Automated CI/CD pipelines.
- Service principal or supported workload identity authentication.
- Private network connectivity.
- Centralized Azure Monitor and Log Analytics.
- Automated infrastructure validation.
- Cost budgets and resource tagging.
- Disaster recovery planning.
- Storage lifecycle management.
- Automated credential rotation.
- Regional deployment optimization.
- Comprehensive security and access reviews.

## 25. Infrastructure Cleanup Strategy

Before removing project resources:

1. Disable scheduled ADF triggers.
2. Export pipeline and dataset definitions.
3. Export Databricks notebooks.
4. Preserve SQL scripts.
5. Preserve architecture diagrams and documentation.
6. Export required testing evidence.
7. Back up any data that must be retained.
8. Revoke unused access tokens.
9. Review remaining Azure resources and dependencies.
10. Delete resources only when they are no longer required.

Resource deletion can permanently remove project data and configuration.

## 26. Conclusion

The Retail Orders Lakehouse integrates Azure SQL Database, Azure Data Factory, ADLS Gen2, Azure Databricks, Azure Key Vault, managed identities, Unity Catalog and Azure Monitor.

The infrastructure provides a functional foundation for secure data ingestion, distributed transformation, analytical storage, workflow orchestration and operational monitoring.

The implementation demonstrates practical Azure data engineering capabilities while retaining documented limitations and future production enhancements.

---

**End of Azure Infrastructure Document**