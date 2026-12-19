# 10 — Design decisions and limitations

Retail Orders Lakehouse | Architecture decision record

## Decisions and trade-offs

| Decision | Rationale | Trade-off |
|---|---|---|
| Azure SQL source | Relational operational data and metadata procedures | Source connectivity and timestamp correctness matter |
| ADF orchestration | Managed scheduling, Copy, dependencies and monitoring | Dynamic expressions and cross-service errors add complexity |
| ADLS Gen2 medallion layers | Separate raw, validated and analytical data | More storage and lifecycle management |
| Bronze Parquet | Columnar, compressed ingestion artifacts | No Delta transaction log for raw files |
| Silver/Gold Delta | Transactional table writes and MERGE | Separate tables are not one atomic transaction |
| Databricks PySpark | Data quality, window deduplication and scalable transformations | Compute cost and runtime configuration |
| Full dimension snapshots | Simple for small reference tables | Repeated copying and same-day version ambiguity |
| Bounded order watermark | Incremental source extraction | Late updates, equal timestamps and deletes need special handling |
| Product SCD1 | Current attributes are sufficient for this demo | Historical product prices/names are not retained |
| Customer SCD2 | Demonstrates customer attribute history | Processing dates and business keys limit historical analytics |
| Current-customer reporting | Avoids SCD join fan-out | Past sales move to current city |
| Reusable failure logger | Consistent audit format and less duplicated logic | Logging failure and duplicate audit rows remain possible |

## Security and deployment

ADF uses a managed identity to retrieve the Databricks token from Key Vault for API calls. Databricks storage access uses the Unity Catalog access connector and external locations. SQL and linked-service authentication must be configured in the target environment. Sanitized exports are reference configurations, not guaranteed one-click deployments. Do not publish credentials, opaque encrypted credential blobs, tokens, personal email addresses or unredacted operational errors. Review resource identifiers and workspace paths before publishing.

## Known limitations and prioritized improvements

| Priority | Limitation | Proposed improvement (not implemented) |
|---|---|---|
| High | Reported watermark precision discrepancy and expression casing mismatch | Exact timestamp round-trip tests; consistent field casing; overlap or composite checkpoint with deduplication |
| High | Previously invalidated/deleted orders may remain in Gold | Explicit delete and invalidation semantics |
| High | Incomplete failure coverage and independent commits | Centralized monitoring, idempotent audit keys, recovery checkpoints |
| High | Current product prices reprice historical facts | Preserve transaction price or effective-dated pricing |
| Medium | Current city reattributes historical revenue | Surrogate customer version key and effective-date join |
| Medium | SCD2 current flag initialized as string | Verify persisted schema and migrate deliberately to Boolean |
| Medium | Processing-date SCD2 and same-day changes | Source effective timestamps and deterministic tie-breakers |
| Medium | Full Silver scans and overwrites | Incremental processing with explicit checkpoint and replay design |
| Medium | Product deduplication has no ordering | Source modification timestamp or deterministic snapshot selection |
| Medium | Notebook run_date unused; hardcoded account | Parameterized environment and true backfill semantics |
| Medium | Old misplaced Bronze folders | Reconcile all records before archival or removal |
| Medium | Silver/Gold status casing differs; empty revenue may be null | Standardized output contract and empty-data tests |
| Low | No demonstrated scale or DR testing | Load tests, cost measurements and restore exercises |

## Cost and operations

The implementation uses a small learning dataset and managed cloud services. No production throughput or cost savings are claimed. Monitor actual Azure usage, stop unnecessary scheduled executions and compute, and retain needed evidence before deleting resources. The trigger has a finite configured end date. Review storage retention and permissions before cleanup.

## Portfolio positioning

Describe the project as an end-to-end Azure data engineering learning implementation with demonstrated functional scenarios, not a production-certified platform. The limitations above are intentionally documented rather than silently corrected. No live resources were changed during this documentation batch.

[Architecture](02_architecture.md) · [Data model](03_data_model.md) · [ADF](05_adf_pipelines.md) · [Databricks](06_databricks_transformations.md) · [Testing](09_testing_and_validation.md)
