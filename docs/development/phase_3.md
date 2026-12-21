# Phase 3 — Bronze Ingestion

**Project:** Market Data Provider Comparison
**Platform:** Databricks Lakehouse
**Status:** Complete
**Validation:** 10 checks passed, 0 failed

## 1. Objective

Implement provider-specific Bronze tables for Alpaca and Yahoo historical market data using Databricks Lakeflow Declarative Pipelines and Auto Loader.

Bronze preserves source observations and extraction history while adding pipeline execution metadata and source-file lineage.

Business normalization, deduplication, and data-quality remediation are responsibilities of Silver.

## 2. Architecture

The Bronze ingestion flow is:

```text
Provider Connectors
       |
       v
Raw Parquet Files
(Unity Catalog Volume)
       |
       v
Lakeflow Declarative Pipeline
       |
       +--------------------+
       |                    |
       v                    v
Alpaca Bronze          Yahoo Bronze
       |                    |
       +--------------------+
                  |
                  v
          Silver (Phase 4)
```

Raw landing location:

`/Volumes/mdc_dev/bronze/raw_market_data/`

Provider-specific directories:

- `provider=alpaca/`
- `provider=yahoo/`

## 3. Bronze Tables

| Provider | Bronze table |
|---|---|
| Alpaca | `mdc_dev.bronze.alpaca_historical_bars` |
| Yahoo | `mdc_dev.bronze.yahoo_historical_bars` |

Each provider has its own Python pipeline source file:

- `pipelines/bronze/alpaca_historical.py`
- `pipelines/bronze/yahoo_historical.py`

Both flows are managed by one Lakeflow Declarative Pipeline.

### 3.1 Ingestion behavior

Both flows use Auto Loader with Parquet as the source format.

Configured behavior includes:

- Incremental file discovery and ingestion.
- Schema evolution using `addNewColumns`.
- Rescued data handling through `_rescued_data`.
- Source-file metadata capture.

Auto Loader checkpointing provides file-level ingestion tracking. It does not perform business-level observation deduplication.

### 3.2 Provider schemas

Bronze retains provider-specific fields and data types.

Yahoo's `Adj Close` and `Stock Splits` columns are renamed to `adj_close` and `stock_splits` to satisfy Delta column-name restrictions.

This is a storage-compatibility adjustment, not business normalization.

The remaining provider-specific schema differences are intentionally preserved for Silver to address.

## 4. Metadata and Lineage

Bronze retains extraction metadata from the raw landing process:

| Column | Description |
|---|---|
| `ingestion_run_id` | Unique identifier for the provider extraction run |
| `ingested_at_utc` | Timestamp associated with raw extraction |

Bronze adds pipeline execution metadata:

| Column | Description |
|---|---|
| `bronze_job_run_id` | Databricks Job run identifier |
| `bronze_ingested_at_utc` | Databricks Job execution timestamp |

Source-file lineage:

| Column | Description |
|---|---|
| `source_file_path` | Original source file path |
| `source_file_name` | Original source file name |
| `source_file_modification_time` | Source file modification timestamp |

### 4.1 Shared execution context

A shared SQL library, `pipelines/run_context.sql`, defines a temporary view containing the Job execution parameters.

The Bronze Python flows read this view using:

```python
spark.read.table("run_context")
```

The Job supplies:

- `{{job.run_id}}`
- `{{job.start_time.timestamp_ms}}`

The timestamp is converted to a Spark timestamp in UTC.

This approach was independently validated using a Python materialized-view smoke test before enabling the provider ingestion flows.

## 5. Databricks Resources

| Resource | Purpose |
|---|---|
| Bronze Lakeflow Declarative Pipeline | Executes both provider ingestion flows |
| Bronze ingestion Job | Triggers the pipeline update |
| Unity Catalog Volume | Stores raw provider Parquet files |
| Bronze schema | Stores provider-specific Delta tables |

The pipeline uses serverless execution and the Advanced edition.

## 6. Validation

Validation notebook:

`docs/validation/phase_3.py`

Executed in Databricks against the deployed Bronze tables and raw landing files.

### 6.1 Validation scope

1. Bronze table existence.
2. Provider-specific required columns.
3. Extraction metadata population.
4. Bronze execution metadata population.
5. Source-file lineage population.
6. Raw landing versus Bronze row-count reconciliation.
7. Row-count reconciliation by extraction run.
8. Bronze execution metadata inspection.
9. Provider-specific observation inspection.
10. Overall validation summary.

### 6.2 Results

| Metric | Result |
|---|---:|
| Total checks | 10 |
| Passed | 10 |
| Failed | 0 |
| Pass rate | 100% |

**Result:** Phase 3 Bronze validation completed successfully.

The validation demonstrated that both provider flows successfully read the shared execution context and populate their respective Bronze tables with the expected metadata.

## 7. Design Decisions

- Maintain separate Bronze tables for each provider.
- Preserve provider-specific observations and source attributes.
- Apply only minimal storage-compatibility column renaming.
- Retain multiple extraction runs in Bronze.
- Do not perform business deduplication in Bronze.
- Use Auto Loader for incremental file ingestion.
- Distinguish extraction metadata from Bronze pipeline execution metadata.
- Use one Lakeflow pipeline for both provider flows.
- Reuse the shared execution-context SQL library across layers.

## 8. Phase Completion

Phase 3 is complete.

Both provider-specific Bronze ingestion flows are deployed and validated in Databricks.

The next phase is **Phase 4 — Silver Normalization and Data Quality**.

Silver will establish common market-bar semantics across providers, handle duplicate observations and corrections, and apply data-quality rules while preserving the Bronze source history.
