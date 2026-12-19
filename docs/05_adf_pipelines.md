# Azure Data Factory — Pipeline Technical Documentation

**Project:** Retail Orders Lakehouse  
**Factory:** `adf-retail-project-vs`  
**Purpose:** Orchestrate SQL ingestion, lakehouse transformations and operational auditing.

## 1. Architecture

Azure SQL Database → ADF ingestion → ADLS Gen2 Bronze → Databricks Silver → Databricks Gold. ADF coordinates execution; Databricks performs transformations. SQL metadata tables retain watermarks and execution audit records.

![Master pipeline](../screenshots/adf/01_master_pipeline.png)

## 2. Artifact inventory

| Artifact | Responsibility |
|---|---|
| [pl-master](../adf/pipelines/pl-master.json) | End-to-end orchestration |
| [pl-ingest-dims](../adf/pipelines/pl-ingest-dims.json) | Full dimension snapshots |
| [pl-ingest-orders](../adf/pipelines/pl-ingest-orders.json) | Incremental order ingestion |
| [pl-log-failure](../adf/pipelines/pl-log-failure.json) | Reusable SQL failure logging |
| [ds_sql_table](../adf/datasets/ds_sql_table.json) | SQL source dataset |
| [ds_adls_parquet](../adf/datasets/ds_adls_parquet.json) | Parameterized Parquet sink |
| [ls_sql](../adf/linked_services/ls_sql.json) | Azure SQL connectivity |
| [ls_adls](../adf/linked_services/ls_adls.json) | ADLS connectivity |
| [ls_databricks](../adf/linked_services/ls_databricks.json) | Databricks job connectivity |
| [tr-retail-daily](../adf/triggers/tr-retail-daily.json) | Daily schedule |

## 3. Master pipeline

The master accepts `pRunDate` (String, default `AUTO`). Variables `vRunDate`, `vSilver` and `vGold` hold the resolved date and notebook results. Concurrency is limited to one master run.

```text
@if(or(empty(pipeline().parameters.pRunDate),equals(pipeline().parameters.pRunDate,'AUTO')),formatDateTime(utcnow(),'yyyy-MM-dd'),pipeline().parameters.pRunDate)
```

AUTO resolves to the UTC calendar date. An explicit date changes the ingestion partition label; it is not a historical source replay.

| Sequence | Activity | Purpose |
|---|---|---|
| 1 | Set Run_date | Resolve run date |
| 2 | Run dimensions | Execute dimension child pipeline and wait |
| 3 | Run orders | Execute incremental child pipeline and wait |
| 4 | Run Silver | Execute Databricks Silver job |
| 5 | Get Databricks Token | Retrieve token from Key Vault |
| 6 | Get Silver Run | Resolve task run ID |
| 7 | Get Silver Output | Retrieve notebook result |
| 8 | Capture Silver Output | Store result in vSilver |
| 9 | Validate Silver | Require positive valid-order count |
| 10 | Run Gold | Execute Gold job |
| 11 | Get Gold Run | Resolve task run ID |
| 12 | Get Gold Output | Retrieve notebook result |
| 13 | Capture Gold Output | Store result in vGold |
| 14 | Log Success | Write SQL audit record |

![Ingestion](../screenshots/adf/01a_master_ingestion.png)
![Silver orchestration](../screenshots/adf/01b_master_silver.png)
![Gold orchestration](../screenshots/adf/01c_master_gold.png)

## 4. Full dimension ingestion

`pl-ingest-dims` accepts `pLoadDate` (String) and `pTable` (Array). The table list contains customers, products and stores. `ForEach_Table` invokes `Copy dim` for each table.

```text
@concat('SELECT * FROM retail.',item().table)
@concat('retail/',item().table,'/ingest_date=',pipeline().parameters.pLoadDate)
```

The destination is the bronze container, using Parquet with Snappy compression. Stores are ingested but are not currently transformed into a Gold dimension. The table list should remain controlled rather than accepting arbitrary SQL identifiers.

![Dimension ingestion](../screenshots/adf/02_dimension_ingestion.png)

## 5. Incremental order ingestion

`pl-ingest-orders` accepts `pLoadDate` (String). The five activities are:

1. Lookup old wm — read `dbo.watermark` for `retail.orders`.
2. Lookup new wm — obtain the maximum source `modified_date`, with a 1900-01-01 fallback.
3. Copy orders — wait for both lookups; copy rows satisfying `modified_date > old_wm AND modified_date <= new_wm`.
4. Update watermark — call `dbo.usp_update_watermark` only after successful copy.
5. set rows_copied — return `rowsCopied` from Copy orders output to the caller.

The lookups can run independently. Copy orders has two retries at 60-second intervals. The watermark is advanced after ingestion, not after Gold completion.

```text
@concat('retail/orders/ingest_date=',trim(pipeline().parameters.pLoadDate))
```

Source timestamps are formatted to milliseconds in the copy predicate. Bronze retains order versions; Silver selects the latest version by order ID. Empty incremental loads can produce empty Parquet files. The exported query was noted to contain a `new_Wm` versus `new_wm` casing discrepancy; verify the deployed expression before redeployment.

![Incremental ingestion](../screenshots/adf/03_incremental_ingestion.png)

## 6. Databricks orchestration

The master executes `job-retail-silver` and `job-retail-gold`, passing the resolved `run_date`. The jobs run `nb-silver` and `nb-gold` respectively. Job activity output supplies a job run ID rather than the notebook's business result.

ADF obtains a Databricks token from Azure Key Vault using its managed identity. Web activities call Jobs API 2.1 `jobs/runs/get` to obtain the task run ID and `jobs/runs/get-output` to obtain the notebook output. The current implementation assumes a single task and uses the first task in the response. Notebook JSON results are captured as strings and parsed using ADF expressions.

Silver returns status, `rows_valid` and `rows_bad`. The validation expression is:

```text
@greater(int(json(variables('vSilver')).rows_valid),0)
```

Gold returns status, `fact_rows`, `sales_rows` and `total_revenue`. The success audit uses Gold fact rows and includes Silver valid/quarantined counts and Gold revenue metrics. Detailed data quality and reconciliation are implemented in the notebooks, not solely in ADF.

## 7. Reusable failure logging

`pl-log-failure` centralizes failure auditing through the `Log Pipeline Failure` stored procedure activity. It calls `[dbo].[usp_log_run]` using `ls_sql`.

| Parameter | Type | Meaning |
|---|---|---|
| pPipelineName | String | Parent pipeline name |
| pRunId | String | Parent run identifier |
| pRunDate | String | Resolved run date |
| pActivityName | String | Failed activity |
| pErrorMessage | String | Activity error message |

The child records status `Failed`, rows processed `0`, and a combined message truncated to 500 characters. Its configured timeout is ten minutes, with two retries and a 30-second retry interval. The child does not deliberately fail after logging.

The master has failure branches for dimension ingestion, order ingestion, Silver and Gold. Each invokes the reusable child with wait-on-completion enabled, then invokes a Fail activity on the logger's Completed dependency. This preserves a failed master outcome even when logging succeeds. It also attempts to propagate failure when the logger itself fails. The four branches do not cover every Web, validation or audit activity.

![Reusable failure logging](../screenshots/adf/04_failure_logging.png)

## 8. Datasets and linked services

`ds_sql_table` uses AzureSqlTable and `ls_sql`; source queries are supplied by the activities rather than a fixed dataset table. `ds_adls_parquet` uses `ls_adls`, AzureBlobFSLocation, Snappy compression and two String parameters:

| Parameter | Binding |
|---|---|
| pContainer | `@dataset().pContainer` — fileSystem |
| pFolder | `@dataset().pFolder` — folderPath |

The sink does not specify a fixed filename. Linked services connect to Azure SQL Database, ADLS Gen2 and Azure Databricks. SQL uses SQL authentication, mandatory encryption and certificate verification. The exported encrypted credentials must not be committed; sanitized exports require environment-specific connection setup before deployment. Databricks PAT retrieval for Web activities uses Key Vault; this is distinct from the linked service authentication configuration.

![Datasets](../screenshots/adf/05_datasets.png)
![Linked services](../screenshots/adf/06_linked_services.png)

## 9. Scheduling

| Property | Value |
|---|---|
| Trigger | tr-retail-daily |
| Type | ScheduleTrigger |
| Frequency | Daily, interval 1 |
| Time zone | India Standard Time |
| Scheduled time | 12:30 PM IST (07:00 UTC) |
| Start boundary | 2026-12-14 06:30 IST |
| End boundary | 2027-01-20 06:30 IST |
| Pipeline | pl-master |
| pRunDate | AUTO |
| Exported runtime state | Started |

The final scheduled occurrence within these boundaries is January 19, 2027. The trigger is intentionally time-limited for the learning environment. The exported state is not a live status check.

![Daily trigger](../screenshots/adf/07_daily_trigger.png)

## 10. Monitoring and execution evidence

ADF Monitor provides pipeline and activity run status, duration and errors. SQL `dbo.pipeline_log` provides business-level audit information. Azure Monitor alert `retail-fail-alert` monitors failed pipeline runs and uses the `ag-retail-pipeline-alerts` action group.

Example audit query:

```sql
SELECT TOP (10) *
FROM dbo.pipeline_log
ORDER BY log_id DESC;
```

### Successful execution

The previously recorded December 19 baseline was 10 valid orders, 2 quarantined orders, 10 fact rows, 10 daily sales rows and total revenue 2386. These are historical baseline values, not live metrics or a newly verified post-refactor run.

![Successful execution](../screenshots/adf/08_successful_execution.png)

### Failure execution

The intentional Silver failure test was performed by raising an exception in the notebook. Expected behavior: Silver fails after configured retries, the reusable logger records the parent failure, the explicit Fail activity fails the master, and Gold does not execute. The project owner confirmed completion of this test and recovery. The post-refactor SQL audit output has not been independently inspected; the other three failure branches have not been independently failure-tested.

![Failed execution](../screenshots/adf/09_failure_execution.png)

## 11. Recovery procedure

1. Identify the failed activity and parent run ID in ADF Monitor.
2. Inspect the audit record and relevant Databricks job error without exposing secrets.
3. Correct the root cause and confirm any intentional test exception is removed.
4. Check the watermark and Bronze partitions before rerunning. A downstream failure does not roll back completed ingestion.
5. Rerun the master when safe, avoiding overlapping ingestion.
6. Verify Silver counts, Gold reconciliation and SQL audit status.
7. Restore the scheduled trigger if it was paused for testing.

Do not reset the watermark blindly. A failed copy may leave partial files; inspect and reconcile before recovery.

## 12. Known limitations and improvements

- Investigate the observed millisecond watermark discrepancy; consider a robust composite watermark or overlap-and-deduplicate strategy.
- Reconcile historical Bronze files written to incorrect paths.
- Make product snapshot selection deterministic when multiple same-day snapshots exist.
- Extend failure logging to Web, validation and success-audit failures; verify the Silver validation Fail message/errorCode mapping.
- Make audit writes idempotent to prevent duplicate records on retries.
- Validate dynamic expression evaluation and casing in the deployed factory.
- Implement true historical replay, deletion handling and invalidation of previously valid facts where required.
- Improve scalability beyond full Silver scans and overwrites; distinguish business-level idempotency from physical file duplication.
- Gold uses current product prices and current customer city attribution rather than historical as-of joins.
- Replace learning-environment credentials with managed identities or secure secret references wherever supported; restrict access and avoid committing credentials.
- Enterprise-scale load testing, disaster recovery and deployment automation remain outside the demonstrated scope.

## 13. Documentation status

This document describes the implemented learning-project design using previously supplied configuration details and owner-confirmed testing. The relative links assume the agreed repository structure. Local JSON files, sanitized credential exports and screenshot paths must be checked before committing. Screenshots 01–03 (including master detail views) were visually reviewed; screenshots 04–09 were confirmed by the project owner without independent visual inspection. This document is not a deployment validation report.
