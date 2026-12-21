# Phase 4 — Silver Normalization and Data Quality

## Objective

Build a unified, standardized Silver market-data table from the provider-specific Bronze tables.

Silver is responsible for:
- Normalizing provider-specific schemas into a common market-bar contract.
- Preserving meaningful provider-specific attributes.
- Deriving timestamps and trading-session classifications.
- Identifying data-quality issues without silently discarding observations.
- Maintaining observation history through Lakeflow AUTO CDC and SCD Type 2.

## Architecture

```text
Alpaca Bronze ──┐
                ├──> standardized_market_bars (temporary view)
Yahoo Bronze ───┘                 │
                                  ▼
                         Lakeflow AUTO CDC
                                  │
                                  ▼
                    silver.silver_market_bars
```

The implementation uses one unified Silver target rather than separate provider-specific Silver tables.

The standardized source is a temporary view, not a persisted intermediate table. This avoids unnecessary storage and an additional managed-table lifecycle.

## Target table

**Table:** `mdc_dev.silver.silver_market_bars`

The table combines Alpaca and Yahoo observations while retaining `provider` as a dimension.

### Standardized market attributes

| Column | Description |
|---|---|
| `provider` | Source provider |
| `symbol` | Instrument symbol |
| `bar_interval` | Bar interval |
| `bar_timestamp_utc` | Standardized UTC bar timestamp |
| `local_timestamp` | Timestamp in America/New_York |
| `trading_date` | Derived local trading date |
| `trading_session` | Derived trading-session classification |
| `open`, `high`, `low`, `close` | OHLC prices |
| `volume` | Bar volume |

### Provider-specific attributes

Provider-specific attributes are retained in the unified schema. Fields that do not apply to a provider are nullable.

| Column | Provider |
|---|---|
| `trade_count` | Alpaca |
| `vwap` | Alpaca |
| `provider_feed` | Alpaca |
| `adjustment` | Alpaca |
| `adj_close` | Yahoo |
| `dividends` | Yahoo |
| `stock_splits` | Yahoo |

This avoids discarding useful provider information merely to enforce a lowest-common-denominator schema.

### Lineage

The table preserves extraction, Bronze processing, Silver processing, and source-file lineage.

- `ingestion_run_id`
- `ingested_at_utc`
- `bronze_job_run_id`
- `bronze_ingested_at_utc`
- `silver_job_run_id`
- `silver_ingested_at_utc`
- `source_file_path`
- `source_file_name`
- `source_file_modification_time`

The shared `run_context.sql` temporary view supplies execution metadata to the pipeline. Each layer assigns its own aliases to distinguish the execution context.

### Data-quality attributes

- `is_valid`
- `quality_issue_codes`
- `has_rescued_data`
- `_rescued_data`

Quality findings are represented explicitly rather than automatically filtering observations out of Silver.

## Timestamp and trading-session logic

All market timestamps are standardized to UTC in `bar_timestamp_utc`.

A separate `local_timestamp` is derived using the `America/New_York` timezone.

Trading sessions are classified using local clock time and half-open intervals:

| Session | Local time |
|---|---|
| Pre-market | 04:00–09:30 |
| Regular | 09:30–16:00 |
| After-hours | 16:00–20:00 |
| Outside defined sessions | All other times |

Boundary behavior:
- 09:30 is classified as regular.
- 16:00 is classified as after-hours.

This is a clock-time classification, not a complete exchange calendar. Holidays and early closes are not yet accounted for.

## SCD Type 2 and AUTO CDC

The unified Silver table uses native Lakeflow AUTO CDC with SCD Type 2 history.

### Business key

```python
[
    "provider",
    "symbol",
    "bar_interval",
    "bar_timestamp_utc",
]
```

Including the provider ensures that observations from different providers remain distinct even when their symbols and timestamps match.

### Sequence ordering

The implementation uses a composite sequence:

```python
sequence_by = F.struct(
    F.col("ingested_at_utc"),
    F.col("bronze_ingested_at_utc"),
)
```

The provider extraction timestamp is the primary observation sequence. Bronze processing time provides a secondary ordering value.

`ingested_at_utc` represents when the provider observation was extracted, not necessarily when the provider internally made a correction.

If multiple conflicting observations share both sequence values, deterministic conflict resolution must be established before relying on AUTO CDC ordering.

### Tracked attributes

Only meaningful market attributes participate in SCD2 change detection:

```python
TRACK_HISTORY_COLUMNS = [
    "open",
    "high",
    "low",
    "close",
    "volume",
    "trade_count",
    "vwap",
    "adj_close",
    "dividends",
    "stock_splits",
    "provider_feed",
    "adjustment",
]
```

Execution metadata, file lineage, derived session fields, and quality metadata are not tracked as market-data changes.

Expected behavior:
- An exact repeat should not create a new SCD2 version.
- A change to a tracked market attribute should create a new version.
- The previous version should receive an end sequence.
- The new version should become the current version.
- Historical versions remain available for analysis.

The table exposes the generated `__START_AT` and `__END_AT` columns.

## Implementation

Primary implementation:

- `pipelines/silver/market_bars.py`
- `pipelines/run_context.sql`
- `resources/pipelines/silver.yml`
- `resources/jobs/silver_transformations.yml`

The Silver Job invokes the Lakeflow pipeline and passes execution parameters:

- `run_id: {{job.run_id}}`
- `ingested_at_ms: {{job.start_time.timestamp_ms}}`

The pipeline creates:
- `run_context` as a temporary view.
- `standardized_market_bars` as a temporary view.
- `silver_market_bars` as the managed streaming table maintained by AUTO CDC.

## Validation

Validation notebook:

`docs/validation/phase_4.py`

The notebook was executed against `mdc_dev.silver.silver_market_bars`.

### Baseline validation results

| Check | Result |
|---|---:|
| Required Silver columns | PASS |
| Provider-specific market attributes | PASS |
| SCD2 start/end columns | PASS |
| Alpaca current observations | 3,176 |
| Yahoo current observations | 3,120 |
| Alpaca symbols | 8 |
| Yahoo symbols | 8 |
| Unified current observations | 6,296 |
| Complete business keys | PASS |
| Unique current business keys | PASS |
| Populated SCD2 start sequence | PASS |
| SCD2 version accounting | PASS |
| Extraction and processing lineage | PASS |
| Source-file lineage | PASS |
| Known UTC-to-New-York conversions | PASS |
| Derived timestamp/session fields | PASS |
| Quality-field consistency | PASS |
| Rescued-data consistency | PASS |
| No persisted intermediate source table | PASS |

**Validation summary:**

- Total checks: 28
- Passed: 28
- Failed: 0
- Total SCD2 versions: 6,296
- Current versions: 6,296
- Historical versions: 0

All 6,296 initial observations were valid, and no rescued records were present.

The timestamp samples confirmed:
- Alpaca AAPL at 13:23 UTC was classified as 08:23 Eastern and pre-market.
- Alpaca and Yahoo AAPL at 14:30 UTC were classified as 09:30 Eastern and regular session.

### Remaining behavioral tests

The baseline validation confirms the initial load and table contract. It does not, by itself, prove the full SCD2 change-handling behavior.

Before considering SCD2 behavior fully verified, run controlled tests:

1. Re-ingest an exact duplicate observation and confirm that it does not create another version.
2. Re-ingest the same business key with a changed tracked market attribute and confirm that the prior version is expired and a new current version is created.
3. Confirm that the original and corrected values remain queryable in the SCD2 history.

These tests should use controlled observations and should not unintentionally alter the baseline dataset.

## Phase 4 status

**Baseline implementation and validation complete.**

The unified Silver table, normalization logic, quality fields, lineage, and initial AUTO CDC load are implemented and validated.

SCD2 correction and exact-repeat behavior remain to be verified through controlled tests before closing the phase entirely.

## Architectural decisions

- Bronze remains provider-specific; Silver is unified.
- Provider-specific attributes are preserved as nullable columns.
- No persisted `silver_market_bars_source` table is maintained.
- Lakeflow AUTO CDC manages SCD2 history.
- Business identity includes provider, symbol, interval, and UTC timestamp.
- Market attributes determine SCD2 changes; ingestion metadata does not.
- Quality findings are retained as metadata rather than silently filtering observations.
- Databricks-native pipeline capabilities are preferred over custom state-management or migration frameworks.
