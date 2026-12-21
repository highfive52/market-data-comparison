# Market Data Provider Comparison
## Project Design & Implementation Plan

**Project:** `market-data-comparison`
**Platform:** Databricks Lakehouse
**Primary Technologies:** Python, Delta Lake, Unity Catalog, Auto Loader, Lakeflow Declarative Pipelines, dbt, Databricks SQL, Streamlit
**Status:** In Development — Phase 2 Complete

---

# 1. DEFINE

## 1.1 Project Purpose and General Description

The purpose of this project is to develop a Databricks-based market data platform that collects, stores, transforms, and compares one-minute stock market bars from two independent market data providers:

- **Alpaca Markets:** Market data using the IEX exchange feed.
- **Yahoo Finance:** Market data collected through the Python `yfinance` library.

The project will implement a Medallion Architecture consisting of Bronze, Silver, and Gold data layers. The architecture will support repeatable data ingestion, historical storage, standardized data transformations, and analytical comparisons between providers.

The resulting analytical data will be exposed through a multi-tab dashboard that allows users to monitor stock prices and trading volumes while evaluating differences between the two data sources.

The project will demonstrate a practical implementation of a modern Databricks lakehouse, incorporating Python-based ingestion, Unity Catalog, Delta Lake, data engineering pipelines, analytical modeling, testing, and dashboard development.

Development will take place locally using WSL2, Git, and `uv`. Databricks will be the execution environment for application workloads, data processing, and application acceptance testing.

## 1.2 Project Goals

The primary goals are:

1. **Data Collection**
   - Develop independent Python connectors for Alpaca and Yahoo Finance.
   - Retrieve one-minute stock OHLCV bars for a configured list of ten symbols.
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
   - Align observations using stock symbol and minute timestamp.
   - Calculate percentage differences between provider prices and volumes.
   - Identify missing, unmatched, and potentially anomalous observations.

4. **Analytics and Visualization**
   - Develop a multi-tab dashboard.
   - Display price and volume information for the ten selected symbols.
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
| M3 – Bronze Layer | Provider-specific Bronze Delta tables | Not Started |
| M4 – Silver Layer | Standardized, validated, and session-classified market data | Not Started |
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

Both sources must support the same configured list of ten stock symbols.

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

The dashboard must provide a consolidated view of the ten selected symbols.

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

The initial classification will distinguish:

- Pre-market.
- Regular trading session.
- After-hours.

Provider-specific session coverage must be preserved in the raw landing and Bronze layers. Session classification and any comparison-specific filtering will occur in Silver.

Provider observations must not be discarded during extraction or raw landing merely to force equivalent row counts.

## 2.2 Technical Requirements

### TR-01: Development Environment

Local development will use:

- Python 3.12.
- `uv` for Python dependency and project management.
- Git for source control.
- Make for common development commands.
- Ruff for linting and formatting.
- pytest for automated testing.

The local environment will be used for source code development, dependency management, code quality checks, packaging, and deployment preparation.

Databricks will be the execution environment for application workloads, data processing, and application acceptance testing. Automated application test execution is intended to take place in Databricks.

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

The solution will use:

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

The project will use separate Unity Catalog catalogs for each deployment environment.

| Environment | Catalog |
|---|---|
| Development | `mdc_dev` |
| QA | `mdc_qa` |
| Production | `mdc_prod` |

Each catalog will contain three schemas:

| Schema | Responsibility |
|---|---|
| `bronze` | Raw provider data and landing-related Delta tables |
| `silver` | Standardized and validated provider data |
| `gold` | Consumer-facing analytical products |

The development catalog and schemas have been created. QA and production catalog provisioning will occur when those environments are introduced.

### TR-05: Data Architecture

The project will implement three data layers, preceded by raw file landing in Unity Catalog Volumes.

**Raw Landing – Unity Catalog Volumes**

Provider-specific Parquet files will be retained in a managed Unity Catalog Volume.

Responsibilities:

- Preserve provider observations in their original provider-specific structure.
- Organize files by provider and ingestion run.
- Retain extraction metadata.
- Support repeatable ingestion and reprocessing.
- Provide the source files for Bronze ingestion.

Initial landing location:

```text
/Volumes/mdc_dev/bronze/raw_market_data/
```

**Bronze – Raw Provider Data**

Separate provider-specific Delta tables:

- `bronze_alpaca_bars`
- `bronze_yfinance_bars`

Responsibilities:

- Ingest landed files using Auto Loader.
- Preserve source observations.
- Capture ingestion and file lineage metadata.
- Retain provider-specific fields.
- Support schema evolution and historical reprocessing.
- Separate source extraction metadata from Bronze processing metadata.

**Silver – Standardized Market Data**

Separate provider-specific Delta tables:

- `silver_alpaca_bars`
- `silver_yfinance_bars`

Responsibilities:

- Standardize column names and data types.
- Normalize timestamps to UTC.
- Apply data quality rules.
- Identify and handle duplicate observations.
- Establish consistent market-data schemas.
- Classify observations by trading session.
- Preserve relevant source and processing lineage.

The Silver layer will distinguish pre-market, regular-session, and after-hours observations. Classification will account for the relevant market timezone and trading calendar.

Natural key:

`symbol + interval + bar_timestamp_utc`

Provider identity remains part of the overall dataset and can be included in shared multi-provider models.

**Gold – Analytical Data Mart**

Primary table:

`gold_market_data_comparison`

Responsibilities:

- Align provider observations.
- Calculate price differences.
- Calculate volume differences.
- Identify unmatched observations.
- Support session-specific comparisons.
- Provide dashboard-ready analytical data.

Gold models should retain the underlying provider values alongside calculated differences.

### TR-06: Ingestion and Lineage Metadata

The architecture distinguishes provider extraction metadata from downstream Bronze processing metadata.

**Extraction metadata**

Added by the provider ingestion workflow before writing the Parquet files:

- `ingestion_run_id`
- `ingested_at_utc`
- Provider-specific extraction attributes.

**Bronze metadata**

Added or captured during Auto Loader ingestion:

- `bronze_ingestion_ts`
- `bronze_run_id`
- `volume_file_name`
- `volume_file_path`
- `volume_file_modification_time`

The original extraction metadata will remain available in Bronze so an observation can be traced back to its provider extraction and source file.

Auto Loader file metadata should be used where appropriate rather than manually reconstructing file lineage in the Python ingestion jobs.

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

- Display ten selected stock symbols.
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

The architecture follows a provider-independent ingestion model.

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
            v               v
       SILVER ALPACA   SILVER YAHOO
       Session Classification and Standardization
            \               /
             \             /
              v           v
              GOLD MART
                  |
                  v
             DATABRICKS SQL
                  |
                  v
           STREAMLIT DASHBOARD
```

The two ingestion processes operate independently and converge in the Silver and Gold layers.

All ingestion, transformation, analytical processing, and application execution will take place in Databricks.

---

# 3. EXECUTION

## 3.1 Implementation Plan

Implementation will proceed incrementally, with each phase deployed and validated in the Databricks development environment before moving to the next.

Local development will produce source-controlled code and deployment artifacts. Databricks will execute the deployed workloads and application tests.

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

Alpaca connector and ingestion:

- Authenticate using API credentials stored in Databricks secrets.
- Request one-minute historical stock bars.
- Explicitly select the IEX feed.
- Use raw adjustments.
- Support multiple symbols.
- Return provider-native Pandas DataFrames.
- Add extraction metadata in the ingestion job.
- Write Parquet files to a managed Unity Catalog Volume.

Yahoo connector and ingestion:

- Retrieve one-minute historical stock bars.
- Support multiple symbols.
- Handle provider limitations and missing data.
- Return provider-native Pandas DataFrames.
- Add extraction metadata in the ingestion job.
- Write Parquet files to a managed Unity Catalog Volume.

Additional tasks:

- Package connector code as a Python wheel.
- Deploy Databricks Jobs using Asset Bundles.
- Parameterize environment-specific catalog, schema, and Volume settings.
- Implement connector unit tests.
- Validate live provider retrieval and landed files in Databricks.

Deliverable: Provider-specific historical ingestion workflows that successfully land raw data in Unity Catalog Volumes.

**Status: Complete**

Both provider connectors and ingestion workflows have been implemented, deployed, and executed successfully in Databricks. Both landed datasets passed Phase 2 validation.

The connector unit-test suite contains tests for both providers. The complete local development check currently reports 13 passing tests. Databricks-based automated test execution remains part of the broader testing and operationalization work; local test results are not represented as cloud test execution.

### Phase 3 – Bronze Ingestion

Implement independent Bronze ingestion workflows using Auto Loader and Lakeflow Declarative Pipelines.

Tasks:

- Create provider-specific Bronze ingestion pipelines.
- Read Parquet files from Unity Catalog Volumes.
- Configure Auto Loader schema inference and evolution.
- Persist provider-specific records in Bronze Delta tables.
- Capture Bronze processing and source-file metadata.
- Preserve extraction run identifiers and timestamps.
- Validate incremental ingestion behavior.
- Execute ingestion and schema validation tests in Databricks.

Deliverable: Provider-specific Bronze Delta tables with source observations and technical ingestion lineage.

### Phase 4 – Silver Transformations

Implement standardized transformations using Lakeflow Declarative Pipelines.

Tasks:

- Read Bronze Delta tables.
- Standardize schemas.
- Normalize timestamps.
- Classify pre-market, regular-session, and after-hours observations.
- Apply data quality rules.
- Handle duplicate observations.
- Identify missing and invalid observations.
- Maintain standardized provider-level datasets.
- Execute transformation and data quality tests in Databricks.

Deliverable: Queryable Silver Delta tables with standardized provider observations, trading-session classification, and validated transformation logic.

### Phase 5 – Gold Data Mart

Develop analytical models using dbt.

Tasks:

- Create provider staging models.
- Align provider observations.
- Join on symbol and minute timestamp.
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

The execution model will initially use scheduled batch ingestion.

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
Silver Transformation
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
Silver Transformation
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

## 3.4 Proposed Repository Structure

```text
market-data-comparison/
│
├── src/
│   └── market_data_comparison/
│       ├── __init__.py
│       ├── config/
│       │   └── __init__.py
│       ├── connectors/
│       │   ├── __init__.py
│       │   ├── alpaca.py
│       │   └── yahoo.py
│       └── jobs/
│           ├── __init__.py
│           ├── alpaca_historical.py
│           └── yahoo_historical.py
│
├── resources/
│   └── jobs/
│       ├── alpaca_historical.yml
│       └── yahoo_historical.yml
│
├── tests/
│   ├── test_smoke.py
│   └── connectors/
│       ├── test_alpaca.py
│       └── test_yahoo.py
│
├── docs/
│   ├── development/
│   │   └── phase_2.md
│   ├── validation/
│   │   └── phase_2.py
│   ├── architecture.md
│   └── project_plan.md
│
├── databricks.yml
├── pyproject.toml
├── uv.lock
├── Makefile
└── README.md
```

The repository will expand as Bronze and Silver pipelines, dbt models, dashboard components, and additional Databricks resources are implemented.

The `tests/` directory contains test source code. Automated application test execution is intended to use Databricks compute rather than the local development environment.

## 3.5 Development and Execution Environment

Development will take place locally using WSL2 and Ubuntu, with Python dependencies managed by `uv`.

Git will serve as the source of truth.

The local environment will be used for:

- Writing and editing Python code.
- Managing dependencies.
- Maintaining project configuration.
- Running Ruff linting and formatting.
- Building Python wheels.
- Managing Git branches and commits.
- Validating Databricks Asset Bundle configuration.
- Deploying application code and resources.

Databricks will be the execution environment for:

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

Testing will be performed at three levels: unit, integration, and user acceptance.

Databricks is the intended execution environment for application tests and acceptance testing. Local development checks are used for code quality and development feedback and are not a substitute for cloud validation.

## 4.1 Unit Testing

Unit testing will validate individual Python components and transformation logic.

Test code will be developed locally and maintained in Git. The configured cloud testing workflow will execute application tests in Databricks.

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
- Percentage difference calculations.
- Null and zero denominator handling.

Testing should use mocked provider responses wherever practical to avoid unnecessary dependence on external APIs.

## 4.2 Integration Testing

Integration testing will validate the interaction between components and the Databricks environment.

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
- Validate duplicate handling.
- Verify trading-session classification.
- Validate data quality rules.
- Confirm timestamps align correctly.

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

Integration tests will execute in Databricks using deployed application components, configured data resources, and appropriate compute.

## 4.3 User Acceptance Testing (UAT)

UAT will be performed within the Databricks development environment to validate that the completed solution satisfies the business requirements.

### UAT-01: Market Data Collection

**Objective:** Confirm both providers successfully supply one-minute market data.

Acceptance criteria:

- Alpaca returns IEX observations.
- Yahoo returns one-minute observations.
- All ten configured symbols are supported.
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

- All ten symbols are displayed.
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
| Date range | December 18–19, 2026 (end exclusive) |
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

The project deliberately preserves provider-native observations in Volume and Bronze. Silver will classify observations into pre-market, regular-session, and after-hours categories so downstream comparisons can apply consistent session filters.

No observations will be discarded or normalized at the raw landing boundary to force equal row counts.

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

## 5.3 Subsequent Phases

| Phase | Description | Status |
|---|---|---|
| Phase 3 | Bronze ingestion with Auto Loader | Not Started |
| Phase 4 | Silver transformations and session classification | Not Started |
| Phase 5 | Gold dbt data mart | Not Started |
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
- Lakeflow manages Silver transformations.
- dbt manages Gold analytical models.
- Databricks SQL serves analytical queries.
- Streamlit provides the dashboard interface.

Avoid multiple tools managing the same data objects.

### Preserve provider observations

Provider-native observations should be retained in the raw landing and Bronze layers. Standardization, session classification, and comparison belong downstream.

### Separate extraction and processing lineage

Provider extraction identifiers and timestamps must remain distinct from Bronze processing identifiers and timestamps.

### Trading-session awareness

Provider coverage differences are expected and must be represented explicitly. Silver will classify sessions rather than forcing provider datasets to have identical row counts.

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
- Ingestion and transformation lineage is available.
- Provider comparisons are calculated and validated.
- The Gold data mart is queryable through Databricks SQL.
- The Streamlit dashboard provides all three required views.
- Automated unit and integration tests pass in Databricks.
- User acceptance criteria are satisfied.
- Deployment and operational documentation are complete.
