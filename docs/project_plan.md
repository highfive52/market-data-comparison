# Market Data Provider Comparison
## Project Design & Implementation Plan

**Project:** `market-data-comparison`
**Platform:** Databricks Lakehouse
**Primary Technologies:** Python, Delta Lake, Unity Catalog, Auto Loader, Lakeflow Declarative Pipelines, dbt, Databricks SQL, Streamlit
**Status:** In Development — Phase 2

---

# 1. DEFINE

## 1.1 Project Purpose and General Description

The purpose of this project is to develop a Databricks-based market data platform that collects, stores, transforms, and compares one-minute stock market bars from two independent market data providers:

- **Alpaca Markets:** Market data using the IEX exchange feed.
- **Yahoo Finance:** Market data collected through the Python `yfinance` library.

The project will implement a Medallion Architecture consisting of Bronze, Silver, and Gold data layers. The architecture will support repeatable data ingestion, historical storage, standardized data transformations, and analytical comparisons between providers.

The resulting analytical data will be exposed through a multi-tab dashboard that allows users to monitor stock prices and trading volumes while evaluating differences between the two data sources.

The project will demonstrate a practical implementation of a modern Databricks lakehouse, incorporating Python-based ingestion, Unity Catalog, Delta Lake, data engineering pipelines, analytical modeling, automated cloud-based testing, and dashboard development.

Development will take place locally using WSL2, Git, and `uv`. Databricks will be the execution environment for application workloads, data processing, and all automated and acceptance testing.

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
   - Execute all application testing and validation within Databricks.
   - Establish repeatable cloud-based test execution.
   - Document the architecture and implementation.

## 1.3 High-Level Milestones

| Milestone | Deliverable | Status |
|---|---|---|
| M1 – Project Foundation | Repository, local development environment, Databricks configuration | Complete |
| M2 – Data Connectors | Alpaca and Yahoo Finance connectors and historical landing workflows | In Progress |
| M3 – Bronze Layer | Provider-specific Bronze Delta tables | Not Started |
| M4 – Silver Layer | Standardized and validated market data | Not Started |
| M5 – Gold Layer | Provider comparison mart | Not Started |
| M6 – Dashboard | Multi-tab market monitoring dashboard | Not Started |
| M7 – Orchestration and Deployment | Automated workloads, testing, scheduling, and operational documentation | Not Started |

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

**All application test execution will take place in Databricks.** Tests will be deployed and executed using Databricks compute and the project's configured deployment and job infrastructure.

Local pytest execution will not be part of the standard development or validation workflow.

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
- Databricks Jobs for ingestion orchestration and test execution.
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
- Preserve relevant source and processing lineage.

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

Finnhub is not part of this project. Alpaca IEX will serve as the comparison baseline.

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

**Tab 3 – Data Quality**

- Display ingestion status.
- Show observations collected by provider.
- Identify missing and unmatched bars.
- Show duplicate and invalid records.
- Display last successful ingestion timestamps.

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

Local development will produce source-controlled code and deployment artifacts. Databricks will execute the deployed workloads and all application tests.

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
- Configure Databricks-based test execution infrastructure.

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
- Implement automated connector tests.
- Validate live provider retrieval and landed files in Databricks.

Deliverable: Provider-specific historical ingestion workflows that successfully land raw data in Unity Catalog Volumes.

**Status: In Progress**

Alpaca historical ingestion has been implemented and validated. Yahoo implementation and automated connector tests remain outstanding.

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
- Apply data quality rules.
- Handle duplicate observations.
- Identify missing and invalid observations.
- Maintain standardized provider-level datasets.
- Execute transformation and data quality tests in Databricks.

Deliverable: Queryable Silver Delta tables with validated transformation logic.

### Phase 5 – Gold Data Mart

Develop analytical models using dbt.

Tasks:

- Create provider staging models.
- Align provider observations.
- Join on symbol and minute timestamp.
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
- Implement symbol and date filters.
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
│           └── alpaca_historical.py
│
├── resources/
│   └── jobs/
│       └── alpaca_historical.yml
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

The `tests/` directory contains test source code. Tests will be deployed and executed in Databricks rather than run from the local development environment.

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
- Automated unit testing.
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

**Local development and cloud execution are intentionally separated.** Source code is maintained locally, but application workloads and all test execution run in Databricks.

---

# 4. TESTING

All automated and acceptance testing will be executed within the Databricks environment.

Local development machines will not execute the project's test suite. Test code will be maintained in the Git repository, deployed to Databricks, and executed using Databricks compute and Jobs.

Testing will be performed at three levels: unit, integration, and user acceptance.

## 4.1 Unit Testing

Unit testing will validate individual Python components and transformation logic.

Test code will be developed locally and committed to Git, but executed in Databricks using the project's configured test jobs and compute resources.

### Connector Tests

Alpaca:

- API response parsing.
- IEX feed selection.
- Raw adjustment selection.
- Multiple-symbol handling.
- Timestamp handling.
- Missing response handling.
- API error handling.

Yahoo:

- yfinance response parsing.
- One-minute interval validation.
- Multiple-symbol handling.
- Timestamp handling.
- Missing response handling.
- API error handling.

### Data Transformation Tests

- Schema consistency.
- Numeric data types.
- Timestamp normalization.
- OHLC validation.
- Volume validation.
- Duplicate identification.
- Percentage difference calculations.
- Null and zero denominator handling.

### Test Execution

- Deploy test code and required dependencies to Databricks.
- Execute unit tests using Databricks Jobs or another configured Databricks compute workflow.
- Capture test results and execution logs.
- Investigate failures using Databricks run output.
- Require passing test results before promoting changes to subsequent development milestones.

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
- Verify data quality rules.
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

### Test Execution

Integration tests will execute in Databricks using the deployed application components, configured data resources, and appropriate compute.

Where appropriate, tests will use dedicated development datasets or isolated test tables to avoid interfering with normal project data.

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

### UAT-05: Data Quality Dashboard

**Objective:** Confirm users can assess data availability and ingestion reliability.

Acceptance criteria:

- Ingestion status is visible.
- Provider record counts are available.
- Missing observations are identifiable.
- Duplicate records are identifiable.
- Data freshness is displayed.

### UAT-06: End-to-End Execution

**Objective:** Validate the entire solution within Databricks.

Acceptance criteria:

- Both ingestion jobs complete successfully.
- Bronze and Silver transformations execute successfully.
- Gold models build successfully.
- Dashboard data refreshes following successful ingestion.
- Operational failures can be identified through logs and job status.
- All required automated tests pass in Databricks.

## 4.4 Test Management and Results

Databricks will serve as the centralized environment for test execution and result inspection.

The testing workflow will:

1. Maintain test source code in the Git repository.
2. Deploy test code and dependencies using Databricks Asset Bundles.
3. Execute unit and integration tests using Databricks compute.
4. Capture execution status, test results, and logs.
5. Investigate and resolve failures through local code changes.
6. Redeploy and rerun affected tests in Databricks.
7. Retain test execution evidence for milestone validation.

The implementation should use dedicated test jobs or tasks so test execution can be performed independently of ingestion and transformation workloads.

Where practical, test results should be made available through Databricks job run history and persisted test reports.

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

**Status: In Progress**

### Alpaca implementation

The Alpaca historical connector and ingestion workflow have been deployed and successfully executed in Databricks.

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

Output file:

```text
/Volumes/mdc_dev/bronze/raw_market_data/
provider=alpaca/
ingestion_run_id=dded0d69-5a58-4fce-a129-0080a70f7008/
data.parquet
```

The Phase 2 validation notebook executed successfully and confirmed:

- Parquet file readability and required schema.
- Expected row count of 3,176.
- All eight requested symbols.
- Provider and extraction metadata.
- Populated extraction timestamps.
- Trading-date consistency.
- Valid OHLC relationships and non-negative volume.
- No duplicate symbol/timestamp combinations.

### Remaining Phase 2 work

- Implement the Yahoo Finance connector.
- Implement the Yahoo historical ingestion Job.
- Deploy and validate the Yahoo workflow in Databricks.
- Implement automated connector tests.
- Execute connector tests in Databricks.
- Validate live retrieval from both providers.

## 5.3 Subsequent Phases

| Phase | Description | Status |
|---|---|---|
| Phase 3 | Bronze ingestion with Auto Loader | Not Started |
| Phase 4 | Silver transformations | Not Started |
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

Provider-native observations should be retained in the raw landing and Bronze layers. Standardization and comparison belong downstream.

### Separate extraction and processing lineage

Provider extraction identifiers and timestamps must remain distinct from Bronze processing identifiers and timestamps.

### Cloud execution

Develop locally, but execute application workloads and all automated tests in Databricks.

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
- Ingestion and transformation lineage is available.
- Provider comparisons are calculated and validated.
- The Gold data mart is queryable through Databricks SQL.
- The Streamlit dashboard provides all three required views.
- Automated unit and integration tests pass in Databricks.
- User acceptance criteria are satisfied.
- Deployment and operational documentation are complete.
