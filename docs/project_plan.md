# Market Data Provider Comparison
## Project Design & Implementation Plan

**Project:** `market-data-comparison`
**Platform:** Databricks Lakehouse
**Primary Technologies:** Python, Delta Lake, Unity Catalog, Auto Loader, Lakeflow Declarative Pipelines, dbt, Databricks SQL, Streamlit
**Status:** In Development — Phases 1–3 Complete; Phase 4 Baseline Complete

---

# 1. DEFINE

## 1.1 Project Purpose and General Description

The purpose of this project is to develop a Databricks-based market data platform that collects, stores, transforms, and compares one-minute stock market bars from two independent market data providers:

- **Alpaca Markets:** Market data using the IEX exchange feed.
- **Yahoo Finance:** Market data collected through the Python `yfinance` library.

The project implements a Medallion Architecture consisting of Bronze, Silver, and Gold data layers, preceded by raw file landing in Unity Catalog Volumes.

The architecture supports repeatable data ingestion, historical storage, standardized data transformations, and analytical comparisons between providers.

The resulting analytical data will be exposed through a multi-tab dashboard that allows users to monitor stock prices and trading volumes while evaluating differences between the two data sources.

The project demonstrates a practical implementation of a modern Databricks lakehouse, incorporating Python-based ingestion, Unity Catalog, Delta Lake, data engineering pipelines, analytical modeling, testing, and dashboard development.

Development takes place locally using WSL2, Git, and `uv`. Databricks is the execution environment for application workloads, data processing, and authoritative application acceptance testing.

## 1.2 Project Goals

The primary goals are:

1. **Data Collection**
   - Develop independent Python connectors for Alpaca and Yahoo Finance.
   - Retrieve one-minute stock OHLCV bars for a configured list of symbols.
   - Support repeatable ingestion of historical and recent market data.

2. **Data Storage**
   - Implement Bronze, Silver, and Gold data layers.
   - Store market data in Delta tables.
   - Maintain historical observations and ingestion lineage.
   - Make collected data accessible through Databricks SQL.

3. **Data Transformation and Comparison**
   - Preserve provider-native observations in Bronze.
   - Standardize provider-specific data structures in Silver.
   - Classify observations by trading session.
   - Maintain historical versions of corrected market observations.
   - Align observations using provider, stock symbol, interval, and minute timestamp.
   - Calculate percentage differences between provider prices and volumes.
   - Identify missing, unmatched, and potentially anomalous observations.

4. **Analytics and Visualization**
   - Develop a multi-tab dashboard.
   - Display price and volume information for the configured symbols.
   - Compare price and volume differences between Alpaca and Yahoo Finance.
   - Provide visibility into ingestion status and data quality.

5. **Engineering and Deployment**
   - Implement source-controlled project development.
   - Use Databricks Asset Bundles for deployment and resource management.
   - Use Databricks Jobs and Lakeflow for workload orchestration.
   - Execute application workloads and acceptance testing within Databricks.
   - Document the architecture and implementation.

## 1.3 High-Level Milestones

| Milestone | Deliverable | Status |
|---|---|---|
| M1 – Project Foundation | Repository, local development environment, Databricks configuration | Complete |
| M2 – Data Connectors | Alpaca and Yahoo Finance connectors and historical landing workflows | Complete |
| M3 – Bronze Layer | Provider-specific Bronze Delta tables | Complete |
| M4 – Silver Layer | Unified standardized, quality-checked, SCD2 market data | Baseline complete; behavioral tests pending |
| M5 – Gold Layer | Provider comparison mart | Not Started |
| M6 – Dashboard | Multi-tab market monitoring dashboard | Not Started |
| M7 – Orchestration and Operationalization | Automated workloads, testing, scheduling, and operational documentation | Not Started |

---

# 2. DESIGN

## 2.1 Business Requirements

### BR-01: Market Data Collection

The platform must collect one-minute stock market bars from two independent providers:

- Alpaca IEX market data.
- Yahoo Finance market data.

Both sources must support the configured list of stock symbols.

### BR-02: Historical Data Availability

Collected market data must be persisted in a queryable storage platform.

Users must be able to retrieve historical one-minute observations without repeatedly requesting the same data from external providers.

### BR-03: Provider Comparison

The platform must support comparison of observations from both providers for the same stock symbol and minute timestamp.

The comparison must include:

- Opening price.
- Highest price.
- Lowest price.
- Closing price.
- Trading volume.

### BR-04: Percentage Difference Analysis

The platform must calculate the percentage difference between provider observations.

The comparison must support analysis by:

- Individual stock symbol.
- Minute timestamp.
- Trading session.
- Selected date range.

### BR-05: Market Monitoring Dashboard

The dashboard must provide a consolidated view of the selected stock symbols.

Users must be able to visualize:

- Stock price movement.
- Trading volume.
- Differences between providers.
- Data availability and quality.

### BR-06: Data Quality and Reliability

The platform must identify:

- Missing observations.
- Duplicate observations.
- Unmatched provider timestamps.
- Invalid market data.
- Ingestion failures.

The system must distinguish missing data from legitimate zero-volume observations.

### BR-07: Trading Session Classification

The platform must identify market observations by trading session.

The initial classification distinguishes:

- Pre-market.
- Regular trading session.
- After-hours.
- Outside defined sessions.

Provider-specific session coverage must be preserved in raw landing and Bronze. Session classification and comparison-specific filtering occur downstream in Silver and Gold.

Provider observations must not be discarded during extraction or raw landing merely to force equivalent row counts.

## 2.2 Technical Requirements

### TR-01: Development Environment

Local development uses:

- Python 3.12.
- `uv` for Python dependency and project management.
- Git for source control.
- Make for common development commands.
- Ruff for linting and formatting.
- pytest for automated testing.

The local environment is used for source code development, dependency management, code quality checks, packaging, and deployment preparation.

Databricks is the execution environment for application workloads, data processing, and application acceptance testing.

### TR-02: Data Providers

**Alpaca**

- Python SDK: `alpaca-py`.
- Historical stock bars API.
- One-minute timeframe.
- Explicit IEX feed selection.
- Raw adjustment selection.
- API credentials managed through Databricks secrets.

**Yahoo Finance**

- Python library: `yfinance`.
- One-minute historical interval.
- Configurable historical retrieval window.
- Provider-specific response handling.

Connectors return provider-native Pandas DataFrames. Cross-provider standardization is performed downstream in Silver.

### TR-03: Databricks Platform

The solution uses:

- Unity Catalog for data governance.
- Unity Catalog Volumes for raw file landing.
- Delta Lake for persistent structured storage.
- Auto Loader for incremental file ingestion.
- Lakeflow Declarative Pipelines for medallion transformations.
- Databricks Jobs for ingestion orchestration and workload execution.
- Databricks SQL for analytical querying.
- Databricks Asset Bundles for deployment and resource management.
- Databricks compute for application execution and testing.

### TR-04: Environment and Catalog Architecture

The project uses separate Unity Catalog catalogs for each deployment environment.

| Environment | Catalog |
|---|---|
| Development | `mdc_dev` |
| QA | `mdc_qa` |
| Production | `mdc_prod` |

Each catalog contains three schemas:

| Schema | Responsibility |
|---|---|
| `bronze` | Provider-specific Bronze data and raw landing Volume |
| `silver` | Unified standardized and validated provider observations |
| `gold` | Consumer-facing analytical products |

The development catalog and schemas have been created. QA and production catalog provisioning will occur when those environments are introduced.

### TR-05: Data Architecture

The project implements three data layers, preceded by raw file landing in Unity Catalog Volumes.

**Raw Landing – Unity Catalog Volumes**

Provider-specific Parquet files are retained in a managed Unity Catalog Volume.

Responsibilities:

- Preserve provider observations in their original provider-specific structure.
- Organize files by provider and ingestion run.
- Retain extraction metadata.
- Support repeatable ingestion and reprocessing.
- Provide the source files for Bronze ingestion.

Current landing location:

```text
/Volumes/mdc_dev/bronze/raw_market_data/
```

**Bronze – Raw Provider Data**

Separate provider-specific Delta tables:

- `mdc_dev.bronze.alpaca_historical_bars`
- `mdc_dev.bronze.yahoo_historical_bars`

Responsibilities:

- Ingest landed files using Auto Loader.
- Preserve source observations.
- Capture Bronze processing and source-file lineage.
- Retain extraction run identifiers and timestamps.
- Preserve provider-specific fields.
- Support schema evolution and incremental ingestion.

Bronze represents provider extraction observations rather than canonical market data. Repeated extraction runs are retained, even when they contain observations for the same business key.

Auto Loader file-processing idempotency does not replace business-level duplicate or correction handling.

**Silver – Unified Standardized Market Data**

Primary table:

`mdc_dev.silver.silver_market_bars`

Silver combines both provider-specific Bronze sources into one standardized table while retaining `provider` as a dimension.

Responsibilities:

- Standardize column names and data types.
- Normalize market timestamps to UTC.
- Derive New York local timestamps and trading dates.
- Classify observations by trading session.
- Preserve meaningful provider-specific market attributes.
- Apply data quality rules and record quality findings.
- Maintain extraction, processing, and source-file lineage.
- Maintain corrected observation history through Lakeflow AUTO CDC and SCD Type 2.

Provider-specific fields are retained as nullable columns rather than discarded to enforce a lowest-common-denominator schema.

The standardized source is a temporary view, `standardized_market_bars`. It is not persisted as an additional Silver table.

**Silver business key:**

`provider + symbol + bar_interval + bar_timestamp_utc`

Provider identity is part of the business key so that observations from different providers remain separate records.

Lakeflow AUTO CDC manages SCD Type 2 history:

- Exact repeats should not create new historical versions.
- Changes to tracked market attributes should create a new version.
- Prior versions are expired and retained.
- The latest version remains current.

**Trading-session classification**

The initial clock-time classification uses `America/New_York`:

| Session | Local time |
|---|---|
| Pre-market | 04:00–09:30 |
| Regular | 09:30–16:00 |
| After-hours | 16:00–20:00 |
| Outside defined sessions | All other times |

Intervals are half-open: 09:30 belongs to regular trading, and 16:00 belongs to after-hours.

This is currently a clock-time classification, not a full exchange calendar. Holiday and early-close handling remains a potential enhancement.

**Gold – Analytical Data Mart**

Planned primary model:

`gold_market_data_comparison`

Responsibilities:

- Align provider observations.
- Calculate price differences.
- Calculate volume differences.
- Identify unmatched observations.
- Support session-specific comparisons.
- Provide dashboard-ready analytical data.

Gold models should retain underlying provider values alongside calculated differences.

### TR-06: Ingestion and Lineage Metadata

The architecture distinguishes provider extraction metadata from downstream processing metadata.

**Extraction metadata**

Added by the provider ingestion workflow before writing Parquet files:

- `ingestion_run_id`
- `ingested_at_utc`
- Provider-specific extraction attributes.

**Bronze metadata**

Added or captured during Auto Loader ingestion:

- `bronze_job_run_id`
- `bronze_ingested_at_utc`
- `source_file_path`
- `source_file_name`
- `source_file_modification_time`

**Silver metadata**

Added during Silver processing:

- `silver_job_run_id`
- `silver_ingested_at_utc`

The original extraction metadata and Bronze lineage remain available in Silver so an observation can be traced through the processing layers to its original extraction and source file.

A shared `run_context.sql` temporary view supplies execution metadata to the pipelines. Each layer assigns its own aliases to distinguish processing context.

Auto Loader file metadata is used where appropriate rather than manually reconstructing file lineage in the Python ingestion jobs.

### TR-07: Data Comparison Calculations

Alpaca IEX will serve as the comparison baseline.

Percentage differences will be calculated as:

`((Yahoo Value - Alpaca Value) / Alpaca Value) * 100`

Calculations will be performed independently for:

- Open price.
- High price.
- Low price.
- Close price.
- Volume.

When the Alpaca baseline is zero or null, the percentage difference will be null.

The model must distinguish matched observations from observations that exist in only one provider.

Comparisons must account for trading-session classification. Session-specific comparisons should not treat legitimate differences in provider coverage as ingestion failures.

### TR-08: Dashboard Requirements

The dashboard will use Streamlit and query Gold-layer data through Databricks SQL.

It will contain three primary tabs:

**Tab 1 – Market Overview**

- Display selected stock symbols.
- Show one-minute price charts.
- Show trading volume charts.
- Allow symbol and date filtering.
- Support provider-specific views or overlays.

**Tab 2 – Provider Comparison**

- Compare Alpaca and Yahoo prices.
- Compare Alpaca and Yahoo trading volumes.
- Display percentage differences over time.
- Compare differences across symbols.
- Display average, median, and maximum differences.
- Support filtering by trading session.

**Tab 3 – Data Quality**

- Display ingestion status.
- Show observations collected by provider.
- Identify missing and unmatched bars.
- Show duplicate and invalid records.
- Display last successful ingestion timestamps.
- Show provider trading-session coverage.

## 2.3 High-Level Data Flow

```text
              DATA PROVIDERS
              /            \
          Alpaca          Yahoo
            |               |
        alpaca-py         yfinance
            |               |
            v               v
       PYTHON CONNECTORS / INGESTION JOBS
            |               |
            v               v
       UNITY CATALOG VOLUME LANDING
       Parquet / Provider / Ingestion Run
            |               |
            v               v
       AUTO LOADER / BRONZE DELTA
            |               |
            \               /
             \             /
              v           v
          STANDARDIZED SILVER VIEW
                    |
                    v
            LAKEFLOW AUTO CDC
                    |
                    v
          UNIFIED SILVER SCD2 TABLE
                    |
                    v
              GOLD DATA MART
                    |
                    v
              DATABRICKS SQL
                    |
                    v
           STREAMLIT DASHBOARD
```

The two ingestion processes operate independently and converge in the unified Silver layer.

All ingestion, transformation, analytical processing, and application execution will take place in Databricks.

---

# 3. EXECUTION

## 3.1 Implementation Plan

Implementation proceeds incrementally, with each phase deployed and validated in the Databricks development environment before moving to the next.

Local development produces source-controlled code and deployment artifacts. Databricks executes the deployed workloads and authoritative application tests.

### Phase 1 – Project Foundation

Create the project repository and establish the development environment.

Tasks:

- Create Git repository.
- Initialize Python project using `uv`.
- Configure dependencies and development tools.
- Create Databricks Asset Bundle configuration.
- Establish Unity Catalog catalog/schema structure.
- Configure Databricks secrets.
- Establish initial Makefile and project documentation.
- Configure the Databricks development environment.

Deliverable: Deployable project skeleton with a working cloud execution environment.

**Status: Complete**

### Phase 2 – Python Data Connectors and Historical Landing

Develop independent connectors and provider-specific historical ingestion workflows.

Tasks:

- Implement Alpaca and Yahoo connectors.
- Retrieve one-minute historical market data.
- Add extraction metadata.
- Write provider-specific Parquet files to a Unity Catalog Volume.
- Package connector code as a Python wheel.
- Deploy Databricks Jobs using Asset Bundles.
- Validate live provider retrieval and landed files in Databricks.

Deliverable: Provider-specific historical ingestion workflows that successfully land raw data in Unity Catalog Volumes.

**Status: Complete**

Both provider connectors and ingestion workflows have been implemented, deployed, and executed successfully in Databricks. Both landed datasets passed Phase 2 validation.

### Phase 3 – Bronze Ingestion

Implement provider-specific Bronze ingestion using Auto Loader and Lakeflow Declarative Pipelines.

Tasks:

- Create provider-specific Bronze ingestion definitions.
- Read Parquet files from Unity Catalog Volumes.
- Configure Auto Loader schema inference and evolution.
- Persist provider-specific records in Bronze Delta tables.
- Capture Bronze processing and source-file metadata.
- Preserve extraction run identifiers and timestamps.
- Validate row counts, schema, and lineage in Databricks.

Deliverable: Provider-specific Bronze Delta tables containing source observations and technical ingestion lineage.

**Status: Complete**

Implemented tables:

- `mdc_dev.bronze.alpaca_historical_bars`
- `mdc_dev.bronze.yahoo_historical_bars`

The Bronze pipeline uses Auto Loader to ingest provider-specific raw Parquet files.

The Phase 3 validation notebook completed successfully:

- Total checks: 10
- Passed: 10
- Failed: 0

The validation confirmed required schemas, metadata, source-to-Bronze row counts, and extraction-run lineage.

### Phase 4 – Silver Transformations

Implement standardized transformations using Lakeflow Declarative Pipelines and native AUTO CDC.

Tasks:

- Read provider-specific Bronze Delta tables.
- Standardize column names and data types.
- Normalize timestamps to UTC.
- Derive local timestamps and trading dates.
- Classify trading sessions.
- Preserve provider-specific market attributes.
- Apply data quality rules.
- Retain extraction, Bronze, Silver, and file lineage.
- Maintain SCD Type 2 history through AUTO CDC.
- Validate the unified Silver table in Databricks.

Deliverable: Unified Silver Delta table with standardized provider observations, trading-session classification, data quality attributes, lineage, and SCD2 history.

**Status: Baseline Complete; SCD2 Behavioral Tests Pending**

Implemented target:

`mdc_dev.silver.silver_market_bars`

The two provider-specific Bronze sources feed a temporary standardized view, which supplies the source for the unified Silver AUTO CDC target.

The baseline Silver validation notebook completed successfully:

- Total checks: 28
- Passed: 28
- Failed: 0

Validated baseline:

| Provider | Current observations | Symbols |
|---|---:|---:|
| Alpaca | 3,176 | 8 |
| Yahoo | 3,120 | 8 |
| **Total** | **6,296** | **8 per provider** |

Additional validation confirmed:

- Complete and unique current business keys.
- Populated SCD2 start sequences.
- Correct initial SCD2 version accounting.
- Populated extraction, Bronze, and Silver lineage.
- Populated source-file lineage.
- Known UTC-to-New-York timestamp conversions.
- Derived timestamp and session fields.
- Consistent quality and rescued-data indicators.
- No persisted intermediate Silver source table.

The initial load contains 6,296 current versions and zero historical versions.

Before fully closing Phase 4, controlled tests must verify that exact duplicate observations do not create new versions and that changed market attributes create new SCD2 versions while preserving the previous values.

### Phase 5 – Gold Data Mart

Develop analytical models using dbt.

Tasks:

- Create provider staging models.
- Align provider observations.
- Join on provider-independent comparison dimensions such as symbol, interval, and minute timestamp.
- Support session-specific comparisons.
- Calculate percentage differences.
- Calculate absolute differences.
- Identify unmatched records.
- Create dashboard-ready analytical models.
- Implement dbt tests.
- Execute dbt builds and tests in Databricks.

Deliverable: `gold_market_data_comparison`.

### Phase 6 – Dashboard Development

Develop the Streamlit dashboard.

Tasks:

- Configure Databricks SQL connectivity.
- Build Market Overview tab.
- Build Provider Comparison tab.
- Build Data Quality tab.
- Implement symbol, date, and session filters.
- Optimize analytical queries.
- Deploy and validate the dashboard in Databricks.

Deliverable: Functional multi-tab dashboard running in the Databricks environment.

### Phase 7 – Orchestration and Operationalization

Implement repeatable orchestration and operational workflows.

Tasks:

- Orchestrate ingestion, Bronze, Silver, and Gold workloads using Databricks Jobs and Lakeflow.
- Configure job dependencies and execution order.
- Configure job schedules.
- Implement retry and recovery behavior.
- Establish operational logging and monitoring.
- Configure repeatable Databricks-based test execution.
- Validate ingestion recovery and reprocessing.
- Document deployment and execution procedures.

Deliverable: Operational development environment and documented runbook.

## 3.2 Implementation Data Flows

The execution model initially uses scheduled batch ingestion.

**Alpaca ingestion flow**

```text
Alpaca Historical API
        |
        v
Alpaca Python Connector
        |
        v
Alpaca Historical Ingestion Job
        |
        v
Unity Catalog Volume / Parquet
        |
        v
Auto Loader / Bronze Delta
        |
        v
Unified Silver Transformation
        |
        v
Gold Comparison Mart
```

**Yahoo ingestion flow**

```text
Yahoo Finance
        |
        v
Yahoo Python Connector
        |
        v
Yahoo Historical Ingestion Job
        |
        v
Unity Catalog Volume / Parquet
        |
        v
Auto Loader / Bronze Delta
        |
        v
Unified Silver Transformation
        |
        v
Gold Comparison Mart
```

**Analytics flow**

```text
Gold Delta Tables
        |
        v
Databricks SQL
        |
        v
Streamlit Application
        |
        +-- Market Overview
        |
        +-- Provider Comparison
        |
        +-- Data Quality
```

Continuous streaming ingestion may be introduced as a future enhancement after the batch implementation is validated.

## 3.3 Selected Tools and Technologies

| Area | Selected Technology |
|---|---|
| Source control | Git / GitHub |
| Local development | WSL2 / Ubuntu |
| Python environment | uv |
| Python version | 3.12 |
| Code quality | Ruff |
| Automated testing | pytest |
| Build automation | Make |
| Market data – Alpaca | alpaca-py |
| Market data – Yahoo | yfinance |
| Data landing | Unity Catalog Volumes |
| Data storage | Delta Lake |
| Data governance | Unity Catalog |
| File ingestion | Auto Loader |
| Data engineering | Lakeflow Declarative Pipelines |
| Orchestration | Databricks Jobs |
| Analytical modeling | dbt-databricks |
| Query engine | Databricks SQL |
| Dashboard | Streamlit |
| Deployment | Databricks Asset Bundles |
| Test execution | Databricks compute and Jobs |

## 3.4 Repository Structure

The repository is organized around provider connectors, ingestion Jobs, Lakeflow pipelines, validation notebooks, and deployment resources.

```text
market-data-comparison/
│
├── src/
│   └── market_data_comparison/
│       ├── __init__.py
│       ├── config/
│       ├── connectors/
│       │   ├── alpaca.py
│       │   └── yahoo.py
│       └── jobs/
│           ├── alpaca_historical.py
│           └── yahoo_historical.py
│
├── pipelines/
│   ├── run_context.sql
│   ├── bronze/
│   │   ├── alpaca_historical.py
│   │   └── yahoo_historical.py
│   └── silver/
│       └── market_bars.py
│
├── resources/
│   ├── jobs/
│   └── pipelines/
│
├── tests/
│   ├── test_smoke.py
│   └── connectors/
│       ├── test_alpaca.py
│       └── test_yahoo.py
│
├── docs/
│   ├── development/
│   │   ├── phase_2.md
│   │   ├── phase_3.md
│   │   └── phase_4.md
│   ├── validation/
│   │   ├── phase_2.py
│   │   ├── phase_3.py
│   │   └── phase_4.py
│   ├── architecture.md
│   └── project_plan.md
│
├── databricks.yml
├── pyproject.toml
├── uv.lock
├── Makefile
└── README.md
```

The repository will expand as Gold models, dashboard components, and additional Databricks resources are implemented.

The `tests/` directory contains test source code. Automated application test execution is intended to use Databricks compute rather than the local development environment.

## 3.5 Development and Execution Environment

Development takes place locally using WSL2 and Ubuntu, with Python dependencies managed by `uv`.

Git serves as the source of truth.

The local environment is used for:

- Writing and editing Python code.
- Managing dependencies.
- Maintaining project configuration.
- Running Ruff linting and formatting.
- Building Python wheels.
- Managing Git branches and commits.
- Validating Databricks Asset Bundle configuration.
- Deploying application code and resources.

Databricks is the execution environment for:

- Python application execution.
- Automated application testing.
- Integration testing.
- Data ingestion.
- Unity Catalog Volume storage.
- Delta table storage.
- Auto Loader execution.
- Lakeflow pipeline execution.
- dbt execution and testing.
- Databricks SQL analytics.
- Streamlit dashboard execution.
- User acceptance testing.

**Local development and cloud execution are intentionally separated.** Source code is maintained locally, but application workloads and authoritative application testing run in Databricks.

---

# 4. TESTING

Testing is performed at three levels: unit, integration, and user acceptance.

Databricks is the intended execution environment for application tests and acceptance testing. Local development checks provide code quality and development feedback and are not a substitute for cloud validation.

## 4.1 Unit Testing

Unit testing validates individual Python components and transformation logic.

Test code is developed locally and maintained in Git. The configured cloud testing workflow will execute application tests in Databricks.

### Connector Tests

Alpaca:

- API response handling.
- IEX feed selection.
- Raw adjustment selection.
- Multiple-symbol handling.
- Timestamp handling.
- Missing response handling.
- API error handling.

Yahoo:

- yfinance response handling.
- One-minute interval selection.
- Multiple-symbol handling.
- Timestamp handling.
- Missing response handling.
- API error handling.

### Data Transformation Tests

- Schema consistency.
- Numeric data types.
- Timestamp normalization.
- Trading-session classification.
- OHLC validation.
- Volume validation.
- Duplicate identification.
- SCD2 version behavior.
- Percentage difference calculations.
- Null and zero denominator handling.

Testing should use mocked provider responses wherever practical to avoid unnecessary dependence on external APIs.

## 4.2 Integration Testing

Integration testing validates the interaction between components and the Databricks environment.

### Provider Integration

- Verify Alpaca authentication and IEX feed selection.
- Verify Yahoo Finance data retrieval.
- Validate the returned one-minute bar structure.
- Confirm both providers return the configured symbols.

### Landing and Bronze Integration

- Verify successful writes to Unity Catalog Volumes.
- Confirm Parquet files are readable.
- Confirm extraction metadata is populated.
- Verify Auto Loader ingestion into Bronze Delta tables.
- Confirm Bronze processing and file lineage metadata.
- Validate repeatable ingestion and schema evolution behavior.

### Silver Integration

- Verify Bronze-to-Silver transformations.
- Confirm standardization of both provider datasets.
- Validate unified business keys.
- Verify SCD2 exact-repeat behavior.
- Verify SCD2 correction behavior.
- Verify trading-session classification.
- Validate data quality rules.
- Confirm timestamps align correctly.
- Confirm provider-specific attributes are preserved.

### Gold Integration

- Verify provider alignment.
- Confirm matched and unmatched observations.
- Validate percentage calculations.
- Confirm expected Gold record counts.
- Execute dbt model and data quality tests.

### Dashboard Integration

- Verify Databricks SQL connectivity.
- Confirm dashboard queries return expected data.
- Validate filters and chart behavior.
- Confirm all three tabs display the correct analytical results.

Integration tests execute in Databricks using deployed application components, configured data resources, and appropriate compute.

## 4.3 User Acceptance Testing (UAT)

UAT will be performed within the Databricks development environment to validate that the completed solution satisfies the business requirements.

### UAT-01: Market Data Collection

**Objective:** Confirm both providers successfully supply one-minute market data.

Acceptance criteria:

- Alpaca returns IEX observations.
- Yahoo returns one-minute observations.
- All configured symbols are supported.
- Data is persisted successfully.

### UAT-02: Historical Data Storage

**Objective:** Confirm collected observations are queryable.

Acceptance criteria:

- Bronze and Silver tables contain expected records.
- Historical observations remain available after subsequent ingestion runs.
- Data can be queried through Databricks SQL.

### UAT-03: Market Overview Dashboard

**Objective:** Confirm users can monitor stock prices and trading volumes.

Acceptance criteria:

- All configured symbols are displayed.
- Price charts show the expected observations.
- Volume charts show the expected observations.
- Date and symbol filters operate correctly.
- Provider data can be distinguished.

### UAT-04: Provider Comparison Dashboard

**Objective:** Confirm differences between Alpaca and Yahoo are calculated and displayed correctly.

Acceptance criteria:

- Matched observations are aligned by symbol and timestamp.
- Price differences are calculated correctly.
- Volume differences are calculated correctly.
- Positive and negative differences are displayed appropriately.
- Unmatched observations are identified.
- Null or zero baseline values do not produce invalid percentages.
- Session-specific comparisons use consistent session classifications.

### UAT-05: Data Quality Dashboard

**Objective:** Confirm users can assess data availability and ingestion reliability.

Acceptance criteria:

- Ingestion status is visible.
- Provider record counts are available.
- Missing observations are identifiable.
- Duplicate records are identifiable.
- Data freshness is displayed.
- Provider session coverage is visible.

### UAT-06: End-to-End Execution

**Objective:** Validate the entire solution within Databricks.

Acceptance criteria:

- Both ingestion jobs complete successfully.
- Bronze and Silver transformations execute successfully.
- Gold models build successfully.
- Dashboard data refreshes following successful ingestion.
- Operational failures can be identified through logs and job status.
- Required automated tests pass in Databricks.

## 4.4 Test Management and Results

Databricks will serve as the centralized environment for authoritative application test execution and result inspection.

The testing workflow will:

1. Maintain test source code in the Git repository.
2. Deploy test code and required dependencies to Databricks.
3. Execute unit and integration tests using Databricks compute.
4. Capture execution status, test results, and logs.
5. Investigate and resolve failures through local code changes.
6. Redeploy and rerun affected tests in Databricks.
7. Retain test execution evidence for milestone validation.

The implementation should use dedicated test jobs or tasks where they provide value and can be integrated into the broader orchestration workflow.

## 4.5 Final Testing Sign-Off

The project will be considered complete when:

1. Both data providers are successfully integrated.
2. Bronze, Silver, and Gold layers are operational.
3. One-minute stock bars are persistently stored and queryable.
4. The provider comparison mart produces validated results.
5. All three dashboard tabs are functional.
6. Unit tests pass in Databricks.
7. Integration tests pass in Databricks.
8. User acceptance criteria are satisfied in Databricks.
9. Deployment and operational documentation are complete.

---

# 5. CURRENT IMPLEMENTATION STATUS

## 5.1 Phase 1 — Project Foundation

**Status: Complete**

The following foundation has been established:

- Git repository and local WSL2 development environment.
- Python project managed by `uv`.
- Python 3.12 configuration.
- Ruff linting and formatting.
- Makefile development commands.
- Databricks CLI profile configuration.
- Databricks Asset Bundle configuration.
- Development catalog `mdc_dev`.
- Bronze, Silver, and Gold schemas.
- Managed Volume `mdc_dev.bronze.raw_market_data`.
- Databricks secrets infrastructure.

## 5.2 Phase 2 — Python Data Connectors and Historical Landing

**Status: Complete**

Both provider connectors and their historical ingestion workflows have been implemented, deployed, and successfully executed in Databricks.

### Alpaca implementation

| Attribute | Result |
|---|---|
| Provider | Alpaca |
| Feed | IEX |
| Adjustment | Raw |
| Interval | 1 minute |
| Trading date | December 18, 2026 |
| Symbols | AAPL, AMD, AMZN, GOOGL, META, MSFT, NVDA, TSLA |
| Rows landed | 3,176 |
| Output format | Parquet |
| Landing destination | `mdc_dev.bronze.raw_market_data` |

Successful ingestion run:

```text
dded0d69-5a58-4fce-a129-0080a70f7008
```

Output:

```text
/Volumes/mdc_dev/bronze/raw_market_data/
provider=alpaca/
ingestion_run_id=dded0d69-5a58-4fce-a129-0080a70f7008/
data.parquet
```

### Yahoo Finance implementation

| Attribute | Result |
|---|---|
| Provider | Yahoo Finance |
| Interval | 1 minute |
| Trading date | December 18, 2026 |
| Symbols | AAPL, AMD, AMZN, GOOGL, META, MSFT, NVDA, TSLA |
| Rows landed | 3,120 |
| Output format | Parquet |
| Landing destination | `mdc_dev.bronze.raw_market_data` |

Successful ingestion run:

```text
5e6cc585-3f65-482d-b9f1-c3e85ff72318
```

Output:

```text
/Volumes/mdc_dev/bronze/raw_market_data/
provider=yahoo/
ingestion_run_id=5e6cc585-3f65-482d-b9f1-c3e85ff72318/
trading_date=2026-12-18/
data.parquet
```

### Provider landing validation

The Phase 2 validation notebook executed successfully in Databricks and confirmed the landed data for both providers.

| Validation result | Alpaca | Yahoo |
|---|---:|---:|
| Rows landed | 3,176 | 3,120 |
| Symbols | 8 | 8 |
| Ingestion run identified | Yes | Yes |
| Parquet readable | Yes | Yes |
| Provider landing validation | Passed | Passed |

Final validation output:

```text
Phase 2 provider landing validation completed successfully.
Trading date: 2026-12-18
Alpaca rows landed: 3176
Yahoo rows landed: 3120
Alpaca ingestion run ID: dded0d69-5a58-4fce-a129-0080a70f7008
Yahoo ingestion run ID: 5e6cc585-3f65-482d-b9f1-c3e85ff72318
```

### Provider observation differences

Alpaca returned 3,176 observations, while Yahoo returned 3,120 observations for the configured symbols and trading date.

The 56-row difference is understood to result from differing market-session coverage. Alpaca's historical IEX data includes pre-market and after-hours observations in addition to regular-session observations, whereas the current Yahoo extraction reflects regular-session observations.

This is an expected provider-data difference, not a landing failure.

The project deliberately preserves provider-native observations in Volume and Bronze. Silver classifies observations into trading sessions so downstream comparisons can apply consistent session filters.

No observations are discarded or normalized at the raw landing boundary to force equal row counts.

### Connector unit tests

The connector unit tests cover both provider implementations.

| Test suite | Result |
|---|---:|
| Alpaca connector | 7 passed |
| Yahoo connector | 5 passed |
| Smoke test | 1 passed |
| **Total** | **13 passed** |

The complete local development check was executed successfully using the project's `uv` environment:

```text
13 passed
```

These results confirm the current local test suite passes. They are not represented as a Databricks test execution.

### Phase 2 deliverables

- [x] Alpaca historical connector.
- [x] Yahoo historical connector.
- [x] Alpaca historical ingestion Job.
- [x] Yahoo historical ingestion Job.
- [x] Python wheel packaging and entry points.
- [x] Databricks Asset Bundle deployment.
- [x] Successful execution of both provider Jobs in Databricks.
- [x] Provider-specific Parquet landing in Unity Catalog Volume.
- [x] Validation of both providers' landed data.
- [x] Connector unit-test implementation.
- [x] Documentation of provider session-coverage differences.

## 5.3 Phase 3 — Bronze Ingestion

**Status: Complete**

Implemented provider-specific Bronze tables:

- `mdc_dev.bronze.alpaca_historical_bars`
- `mdc_dev.bronze.yahoo_historical_bars`

The Bronze pipeline uses Auto Loader to incrementally ingest Parquet files from the Unity Catalog Volume.

### Bronze implementation

- Provider-specific ingestion definitions.
- Auto Loader schema inference and evolution.
- Rescued-data column support.
- Source-file path, name, and modification-time metadata.
- Bronze execution identifiers and timestamps.
- Preservation of provider extraction metadata.
- Repeatable ingestion of separate extraction runs.

A shared `run_context.sql` temporary view supplies pipeline execution metadata. Bronze maps the shared context to:

- `bronze_job_run_id`
- `bronze_ingested_at_utc`

This keeps Bronze processing lineage distinct from the original extraction metadata.

### Bronze validation

Validation notebook:

`docs/validation/phase_3.py`

The notebook executed successfully in Databricks.

```text
Total checks: 10
Passed: 10
Failed: 0
Phase 3 Bronze validation completed successfully.
```

The validation confirmed:

- Required provider-specific Bronze columns.
- Provider-specific market attributes.
- Extraction and Bronze metadata.
- Source-to-Bronze row counts.
- Ingestion-run lineage.

### Phase 3 deliverables

- [x] Alpaca Bronze table.
- [x] Yahoo Bronze table.
- [x] Auto Loader ingestion.
- [x] Schema evolution configuration.
- [x] Rescued-data support.
- [x] Source-file lineage.
- [x] Bronze execution metadata.
- [x] Databricks validation notebook.
- [x] All 10 Bronze validation checks passed.

## 5.4 Phase 4 — Silver Transformations

**Status: Baseline Complete; SCD2 Behavioral Tests Pending**

The Silver implementation combines both provider-specific Bronze sources into a unified standardized market-data table.

### Silver target

```text
mdc_dev.silver.silver_market_bars
```

### Standardization

The Silver pipeline:

- Reads Alpaca and Yahoo Bronze tables.
- Projects provider-specific fields into a common schema.
- Retains meaningful provider-specific market attributes.
- Normalizes timestamps to UTC.
- Derives New York local timestamps and trading dates.
- Classifies observations by trading session.
- Adds data-quality attributes.
- Preserves extraction, Bronze, Silver, and source-file lineage.

Provider-specific fields are represented as nullable columns in the unified table.

### Silver architecture

The implementation uses:

```text
Alpaca Bronze ──┐
                ├──> standardized_market_bars (temporary view)
Yahoo Bronze ───┘                 |
                                  v
                         Lakeflow AUTO CDC
                                  |
                                  v
                    silver_market_bars (SCD2)
```

There is no persisted `silver_market_bars_source` intermediate table.

### Business key and history

The Silver business key is:

```text
provider + symbol + bar_interval + bar_timestamp_utc
```

Lakeflow AUTO CDC manages SCD Type 2 history.

The sequence uses provider extraction time, with Bronze processing time as a secondary ordering value.

Tracked market attributes include:

- OHLCV.
- Trade count.
- VWAP.
- Adjusted close.
- Dividends.
- Stock splits.
- Provider feed.
- Adjustment.

Ingestion metadata, processing metadata, file lineage, derived fields, and quality fields do not independently create new market-data versions.

### Baseline validation

Validation notebook:

`docs/validation/phase_4.py`

The notebook executed successfully in Databricks.

```text
Total checks: 28
Passed: 28
Failed: 0

Silver target: mdc_dev.silver.silver_market_bars
Total SCD2 versions: 6,296
Current versions: 6,296
Historical versions: 0

Phase 4 Silver validation completed successfully.
```

### Validated baseline observations

| Provider | Total versions | Current versions | Historical versions | Symbols |
|---|---:|---:|---:|---:|
| Alpaca | 3,176 | 3,176 | 0 | 8 |
| Yahoo | 3,120 | 3,120 | 0 | 8 |
| **Total** | **6,296** | **6,296** | **0** | **8 per provider** |

All 6,296 initial observations were valid. No rescued records were present.

The validation also confirmed:

- Required standardized and provider-specific columns.
- SCD2 start and end columns.
- Complete business keys.
- One current version per business key.
- Populated SCD2 start sequences.
- Populated extraction, Bronze, and Silver lineage.
- Populated source-file lineage.
- Known UTC-to-New-York timestamp conversions.
- Derived timestamp and session fields.
- Consistent quality and rescued-data indicators.
- No persisted intermediate Silver source table.

### Remaining Phase 4 work

The baseline validation confirms the initial load and table contract. It does not yet prove the full SCD2 change-handling behavior.

Controlled tests remain:

1. Re-ingest an exact duplicate observation and verify that no new SCD2 version is created.
2. Re-ingest an observation with the same business key and a changed tracked market attribute.
3. Verify that the previous version is expired and the corrected observation becomes current.
4. Verify that both historical and current values remain queryable.

### Phase 4 deliverables

- [x] Unified Silver target.
- [x] Provider standardization.
- [x] Provider-specific attributes preserved.
- [x] UTC timestamp normalization.
- [x] New York local timestamp derivation.
- [x] Trading-session classification.
- [x] Data-quality attributes.
- [x] Extraction and processing lineage.
- [x] Source-file lineage.
- [x] Lakeflow AUTO CDC configuration.
- [x] SCD2 target schema.
- [x] Silver validation notebook.
- [x] All 28 baseline validation checks passed.
- [ ] Exact-repeat SCD2 behavioral test.
- [ ] Changed-observation SCD2 behavioral test.

## 5.5 Subsequent Phases

| Phase | Description | Status |
|---|---|---|
| Phase 5 | Gold dbt analytical models | Not Started |
| Phase 6 | Streamlit dashboard | Not Started |
| Phase 7 | Orchestration and operationalization | Not Started |

---

# 6. IMPLEMENTATION PRINCIPLES

The following principles guide implementation decisions throughout the project.

### Databricks-native capabilities first

Use managed Databricks capabilities for deployment, storage, ingestion, transformation, orchestration, and analytical execution rather than recreating those capabilities in custom Python infrastructure.

### Clear ownership boundaries

- Python connectors retrieve provider data.
- Databricks ingestion Jobs manage extraction metadata and raw file landing.
- Unity Catalog Volumes retain raw provider files.
- Auto Loader and Lakeflow manage Bronze ingestion.
- Lakeflow manages Silver transformations and SCD2 history.
- dbt manages Gold analytical models.
- Databricks SQL serves analytical queries.
- Streamlit provides the dashboard interface.

Avoid multiple tools managing the same data objects.

### Preserve provider observations

Provider-native observations are retained in raw landing and Bronze. Standardization, session classification, quality assessment, and comparison belong downstream.

Bronze is an observation-preservation layer, not a business deduplication or canonicalization layer.

### Separate extraction and processing lineage

Provider extraction identifiers and timestamps remain distinct from Bronze and Silver processing identifiers and timestamps.

### Unified Silver model

Bronze remains provider-specific. Silver standardizes the provider datasets into one unified table while preserving provider identity and meaningful provider-specific attributes.

### Explicit SCD2 change tracking

Only meaningful market attributes determine whether a new historical version is created.

Ingestion metadata, processing metadata, and technical lineage do not independently create market-data history.

### Trading-session awareness

Provider coverage differences are expected and must be represented explicitly. Silver classifies sessions rather than forcing provider datasets to have identical row counts.

### Cloud execution

Develop locally, but execute application workloads and authoritative application tests in Databricks.

### Incremental implementation

Complete and validate each phase in the development environment before introducing additional architectural complexity or promoting workloads to subsequent environments.

### Environment separation

Use separate Unity Catalog catalogs for development, QA, and production. Keep application code reusable across environments and manage environment-specific configuration through Databricks Asset Bundles.

---

# 7. PROJECT COMPLETION CRITERIA

The project will be considered complete when:

- Both market data providers are integrated.
- Historical ingestion is repeatable.
- Provider observations are retained in Unity Catalog Volumes.
- Bronze, Silver, and Gold layers are operational.
- Trading-session classification is implemented.
- SCD2 correction and exact-repeat behavior are validated.
- Ingestion and transformation lineage is available.
- Provider comparisons are calculated and validated.
- The Gold data mart is queryable through Databricks SQL.
- The Streamlit dashboard provides all three required views.
- Automated unit and integration tests pass in Databricks.
- User acceptance criteria are satisfied.
- Deployment and operational documentation are complete.
