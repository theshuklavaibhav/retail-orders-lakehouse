# 08 — Monitoring and recovery

Retail Orders Lakehouse | Operational runbook

## Monitoring layers

| Layer | Evidence / purpose |
|---|---|
| ADF Monitor | Pipeline and activity status, run ID, errors and retries |
| Databricks Jobs | Silver and Gold task status and notebook output |
| Azure Monitor | `retail-fail-alert`, PipelineFailedRuns > 0, severity 3 |
| Action group | `ag-retail-pipeline-alerts`, email notification |
| Azure SQL | `dbo.pipeline_log`, durable application audit records |

The project history reports a failure email after an intentional Silver failure on December 14. Notification latency is not an SLA. The daily trigger is configured for 12:30 PM IST, with an end date of January 20, 2027 at 06:30 IST.

## Audit logging

`dbo.usp_log_run` writes pipeline name, run ID, status, rows processed and message to `dbo.pipeline_log`. Success logging includes Silver valid/quarantine counts and Gold fact/sales counts and revenue. The reusable `pl-log-failure` pipeline receives five string parameters: `pPipelineName`, `pRunId`, `pRunDate`, `pActivityName`, `pErrorMessage`. It logs status Failed, rows 0 and a message truncated to 500 characters. Its stored procedure activity has two retries, 30-second interval and ten-minute timeout.

The master invokes the child on failures of dimension ingestion, order ingestion, Silver execution and Gold execution. It waits for completion, then executes a Fail activity on the logger's Completed dependency. This preserves parent failure even if logging fails. The logger itself does not deliberately fail after a successful audit write.

![Reusable logging](../screenshots/adf/04_failure_logging.png)
![Failed execution](../screenshots/adf/09_failure_execution.png)
![Successful execution](../screenshots/adf/08_successful_execution.png)

## Investigation queries (read-only)

```sql
SELECT TOP (10) log_id, pipeline_name, run_id, status,
       rows_processed, message, logged_at
FROM dbo.pipeline_log ORDER BY log_id DESC;

SELECT table_name, last_modified
FROM dbo.watermark WHERE table_name = 'retail.orders';
```

Correlate the parent run ID with ADF Monitor. Inspect the failed activity and Databricks task error before attempting recovery. Failure rows with zero processed rows are a logging convention, not proof that no data was written.

## Recovery runbook

1. Identify the failed activity and its error. Prevent overlapping manual and scheduled runs.
2. Determine whether Bronze Copy and watermark update completed. Inspect the expected partition and reconcile source data before considering any watermark change.
3. Correct the root cause. For an intentional notebook failure, remove the injected exception.
4. Rerun the master with the appropriate run-date label. Do not blindly reset the watermark or delete Bronze data.
5. Verify Silver reconciliation, Gold revenue/order reconciliation and the successful SQL audit record.
6. Restore the trigger if paused and confirm its schedule and expiry.

The intentional Silver failure and recovery after the reusable logger refactor were reported completed by the project owner. The other three failure branches were not separately failure-injected after refactoring. No new run was executed for this documentation.

## Evidence to collect (pending local confirmation)

Save existing views, not new test runs, under `screenshots/monitoring/`:

- `01_alert_rule.png` — alert condition and severity.
- `02_action_group.png` — action group and email action; mask personal address.
- `03_failure_email.png` — existing alert email, with personal information masked.
- `04_sql_audit_log.png` — recent failure and success records.

These are proposed filenames; they are not claims that the files already exist.

## Limitations

The four reusable branches do not cover every Web, validation or logging failure. Audit retry can duplicate rows after an ambiguous commit. Raw expression serialization in exported parameters requires runtime verification. There is no demonstrated disaster recovery, automated rollback, or atomic multi-table commit. Restrict access to error logs and redact secrets before publishing.

[Master pipeline](../adf/pipelines/pl-master.json) · [Failure logger](../adf/pipelines/pl-log-failure.json) · [Silver job evidence](../screenshots/databricks/11_silver_job_success.png) · [Gold job evidence](../screenshots/databricks/12_gold_job_success.png)
