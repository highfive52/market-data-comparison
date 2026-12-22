# Phase 5 – Gold Analytics with dbt

## Objective

Implement the Gold analytics layer using dbt, with Databricks as the execution and storage platform.

The Gold layer provides a consumer-facing representation of current market-bar observations from the unified Silver table. It removes Silver's historical versioning and operational metadata while retaining the market data and trading context needed for downstream analytics and dashboards.

**Architecture principle:** Develop transformations locally with dbt, but let Databricks execute the transformations and own the resulting analytical data products.

## Architecture

The Phase 5 data flow is:

```text
Alpaca Bronze ─┐
               ├──> Silver: silver_market_bars
Yahoo Bronze ──┘             │
                             │
                       dbt transformation
                             │
                             ▼
                   Gold: gold_market_bars
                             │
                             ▼
                  Databricks SQL dashboards
```

- Bronze preserves provider-specific source observations.
- Silver standardizes market data, applies data quality logic, and maintains SCD Type 2 history.
- dbt transforms the current Silver records into the consumer-facing Gold table.
- Databricks stores and serves the Gold analytical product.

## Gold data contract

### Table

`mdc_dev.gold.gold_market_bars`

### Source

`mdc_dev.silver.silver_market_bars`

### Grain

One record per:

- `provider`
- `symbol`
- `bar_interval`
- `bar_timestamp_utc`

### Current-record filtering

Silver maintains historical versions using SCD Type 2 fields. Gold includes only active records:

```sql
WHERE __END_AT IS NULL
```

Gold does not independently deduplicate observations or filter records using `is_valid`. It carries forward all current Silver records.

### Gold columns

| Category | Columns |
|---|---|
| Provider and identity | `provider`, `symbol`, `bar_interval`, `bar_timestamp_utc` |
| Trading context | `trading_date`, `trading_session`, `local_timestamp` |
| Market data | `open`, `high`, `low`, `close`, `volume` |
| Provider-specific attributes | `trade_count`, `vwap`, `adj_close`, `dividends`, `stock_splits`, `provider_feed`, `adjustment` |

### Excluded Silver metadata

Gold intentionally excludes implementation and operational metadata:

- SCD2 fields: `__START_AT`, `__END_AT`
- Extraction metadata: `ingestion_run_id`, `ingested_at_utc`
- Bronze processing metadata: `bronze_job_run_id`, `bronze_ingested_at_utc`
- Silver processing metadata: `silver_job_run_id`, `silver_ingested_at_utc`
- File metadata: `source_file_path`, `source_file_name`, `source_file_modification_time`
- Internal processing and quality fields: `_rescued_data`, `has_rescued_data`, `quality_issue_codes`, `is_valid`

This keeps Gold focused on analytical consumption rather than ingestion and pipeline operations.

## dbt implementation

### Local development environment

The dbt CLI is installed independently of the application's Python environment using `uv tool`.

This separation is intentional. The application and dbt adapter have conflicting `databricks-sdk` dependency requirements, so dbt is isolated rather than introducing adapter dependencies into the application environment.

Installed versions:

| Component | Version |
|---|---|
| dbt Core | 1.12.8 |
| dbt Databricks adapter | 1.13.2 |

The dbt project is located at:

`dbt/market_data_comparison/`

The dbt profile is configured in `~/.dbt/profiles.yml` and uses Databricks OAuth authentication with the development catalog, Gold schema, and Serverless Starter Warehouse.

Credentials are kept outside the repository.

### Project configuration

The dbt project uses:

- Project name: `market_data_comparison`
- Profile: `market_data_comparison`
- Development target: `dev`
- Default Gold model materialization: `table`

### Gold model

Model path:

`dbt/market_data_comparison/models/gold/gold_market_bars.sql`

The model selects the consumer-facing fields from Silver and filters for current SCD2 records.

```sql
{{
    config(
        materialized="table"
    )
}}

SELECT
    provider,
    symbol,
    bar_interval,
    bar_timestamp_utc,
    trading_date,
    trading_session,
    local_timestamp,
    open,
    high,
    low,
    close,
    volume,
    trade_count,
    vwap,
    adj_close,
    dividends,
    stock_splits,
    provider_feed,
    adjustment

FROM mdc_dev.silver.silver_market_bars

WHERE __END_AT IS NULL
```

The model is materialized as a Databricks table in `mdc_dev.gold`.

### dbt tests

Seven tests enforce the Gold model contract:

| Test | Validation |
|---|---|
| `not_null_gold_market_bars_provider` | Provider is populated |
| `not_null_gold_market_bars_symbol` | Symbol is populated |
| `not_null_gold_market_bars_bar_interval` | Bar interval is populated |
| `not_null_gold_market_bars_bar_timestamp_utc` | UTC bar timestamp is populated |
| `gold_market_bars_unique_grain` | Business key is unique |
| `gold_market_bars_schema_contract` | Gold contains exactly the expected columns |
| `gold_market_bars_provider_symbol_coverage` | Gold preserves current Silver provider/symbol coverage |

The schema and generic tests are defined in:

`dbt/market_data_comparison/models/gold/schema.yml`

The singular SQL tests are defined in:

`dbt/market_data_comparison/tests/`

### Build execution

Run dbt commands from the dbt project directory:

```bash
cd dbt/market_data_comparison
```

Build the Gold model and execute its associated tests:

```bash
dbt build --select gold_market_bars
```

The build is also deployed as a Databricks Job:

- Job resource: `gold_dbt_job`
- Job name: `[dev] MDC - Gold dbt Build`
- Task: `build_gold`
- Execution: Databricks serverless environment
- dbt command: `dbt build --select gold_market_bars`
- dbt dependencies: dbt Core 1.12.8 and dbt Databricks 1.13.2

The Databricks Job runs the deployed dbt project and executes the transformation and tests on Databricks.

**Build result: PASS**

| Component | Result |
|---|---:|
| Gold table model | PASS |
| dbt data tests | 7/7 PASS |
| Total dbt build resources | 8/8 PASS |
| Warnings | 0 |
| Errors | 0 |
| Skipped | 0 |

The successful Job execution confirms that the deployed project, serverless environment, dbt dependencies, Databricks connection, model, and tests work together.

## Validation

Validation is performed at two levels:

1. dbt tests verify the Gold model's schema, grain, required fields, and provider/symbol coverage.
2. A Databricks validation notebook verifies the Gold table against the complete current Silver record set.

### Current Silver versus Gold row counts

The initial validation compared current Silver records with Gold records by provider.

```sql
WITH silver_current AS (
    SELECT provider, COUNT(*) AS row_count
    FROM mdc_dev.silver.silver_market_bars
    WHERE __END_AT IS NULL
    GROUP BY provider
),
gold AS (
    SELECT provider, COUNT(*) AS row_count
    FROM mdc_dev.gold.gold_market_bars
    GROUP BY provider
)
SELECT
    COALESCE(s.provider, g.provider) AS provider,
    s.row_count AS silver_current_rows,
    g.row_count AS gold_rows,
    g.row_count - s.row_count AS difference
FROM silver_current s
FULL OUTER JOIN gold g
    ON s.provider = g.provider
ORDER BY provider;
```

**Validation result: PASS**

| Provider | Current Silver rows | Gold rows | Difference |
|---|---:|---:|---:|
| Alpaca | 3,176 | 3,176 | 0 |
| Yahoo | 3,120 | 3,120 | 0 |
| **Total** | **6,296** | **6,296** | **0** |

### Databricks validation notebook

Notebook:

`notebooks/validation/phase_5.py`

The notebook performs 13 checks:

| Validation | Result |
|---|---|
| Silver source table exists | PASS |
| Gold target table exists | PASS |
| Silver contains required source columns | PASS |
| Gold contains all contract columns | PASS |
| Gold contains only contract columns | PASS |
| Gold excludes operational and SCD2 metadata | PASS |
| Current Silver and Gold total row counts match | PASS |
| Current Silver and Gold row counts match by provider | PASS |
| Gold business-key columns are non-null | PASS |
| Gold business key is unique | PASS |
| Gold preserves Silver provider and symbol coverage | PASS |
| Gold contains every current Silver contract record | PASS |
| Gold contains no additional or altered contract records | PASS |

**Notebook validation result: 13/13 PASS**

The final two checks compare the complete Gold contract records with current Silver records in both directions. This verifies record-level parity rather than relying only on aggregate counts.

### Final validation summary

| Validation layer | Checks passed |
|---|---:|
| dbt build, including model | 8/8 |
| Databricks validation notebook | 13/13 |
| **Total** | **21/21** |

The Gold table contains exactly the current Silver contract records: 6,296 rows across Alpaca and Yahoo, with no missing, additional, or altered records.

## Scope decisions

The initial Gold implementation intentionally remains small.

- Gold contains current market-bar records, not the complete SCD2 history.
- No additional persisted staging model is required for a direct Silver-to-Gold transformation.
- Provider-specific market attributes remain available in Gold.
- Data quality flags and ingestion audit fields remain in Silver rather than being exposed as Gold market attributes.
- Cross-provider comparison calculations are deferred to dashboard datasets initially. A separate dbt model can be introduced later if those calculations become a reusable analytical product.
- Gold does not filter out records based on `is_valid` at this stage.

## Phase 5 outcome

Phase 5 establishes a working dbt transformation from the unified Silver table into a Databricks-managed Gold table.

The implementation demonstrates:

- Local dbt development with an isolated tool environment.
- Databricks execution through a deployed serverless Job.
- Consumer-oriented analytical data modeling.
- Automated schema, uniqueness, non-null, and coverage tests.
- End-to-end validation against current Silver records.
- Preservation of current market data across multiple providers.

The Gold model and all associated tests execute successfully in the Databricks Job. The independent validation notebook confirms exact record-level parity with current Silver data.

**Phase 5 status: Complete.**

## Next phase

Phase 6 will build two Databricks SQL dashboards using Gold:

1. **Provider Market Data Explorer** — a Yahoo Finance-style price and volume view with symbol and provider selection.
2. **Provider Comparison** — a comparison of Alpaca and Yahoo prices and volumes at matching bar timestamps, using percentage differences and a combined chart.

These dashboards will demonstrate the analytical value of the multi-provider data platform.
