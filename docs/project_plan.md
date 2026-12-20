# Market Data Provider Comparison
## Project Design & Implementation Plan

**Project:** `market-data-provider-comparison`
**Platform:** Databricks Lakehouse
**Primary Technologies:** Python, Delta Lake, Lakeflow Declarative Pipelines, dbt, Streamlit
**Status:** Proposed Design

---

# 1. DEFINE

## 1.1 Project Purpose and General Description

The purpose of this project is to develop a Databricks-based market data platform that collects, stores, transforms, and compares one-minute stock market bars from two independent market data providers:

- **Alpaca Markets:** Free market data API using the IEX exchange feed.
- **Yahoo Finance:** Market data collected through the Python `yfinance` library.

The project will implement a Medallion Architecture consisting of Bronze, Silver, and Gold data layers. The architecture will support repeatable data ingestion, historical storage, standardized data transformations, and analytical comparisons between providers.

The resulting analytical data will be exposed through a multi-tab dashboard that allows users to monitor stock prices and trading volumes while evaluating differences between the two data sources.

The project will demonstrate a practical implementation of a modern Databricks lakehouse, incorporating Python-based ingestion, Delta Lake storage, data engineering pipelines, analytical modeling, and dashboard development.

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
   - Standardize provider-specific data structures.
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
   - Use Databricks Asset Bundles for deployment and job orchestration.
   - Establish automated testing and validation.
   - Document the architecture and implementation.

## 1.3 High-Level Milestones

| Milestone | Deliverable |
|---|---|
| M1 – Project Foundation | Repository, environment, Databricks configuration |
| M2 – Data Connectors | Alpaca and Yahoo Finance Python connectors |
| M3 – Bronze Layer | Provider-specific raw Delta tables |
| M4 – Silver Layer | Standardized and validated market data |
| M5 – Gold Layer | Provider comparison mart |
| M6 – Dashboard | Multi-tab market monitoring dashboard |
| M7 – Testing and Deployment | Automated tests, acceptance testing, documentation |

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

The project will use:

- Python 3.12.
- `uv` for Python environment and dependency management.
- Git for source control.
- Make for common development commands.
- Ruff for linting and formatting.
- pytest for automated testing.

### TR-02: Data Providers

**Alpaca**

- Python SDK: `alpaca-py`.
- Historical stock bars API.
- One-minute timeframe.
- Explicit IEX feed selection.
- API credentials managed through Databricks secrets.

**Yahoo Finance**

- Python library: `yfinance`.
- One-minute historical interval.
- Configurable historical retrieval window.
- Provider-specific response normalization.

Both connectors must implement consistent output contracts while retaining provider-specific metadata.

### TR-03: Databricks Platform

The solution will use:

- Unity Catalog for data governance.
- Delta Lake for persistent storage.
- Databricks Jobs for ingestion orchestration.
- Lakeflow Declarative Pipelines for medallion transformations.
- Databricks SQL for analytical querying.
- Databricks Asset Bundles for deployment.

### TR-04: Data Architecture

The project will implement three data layers.

**Bronze – Raw Provider Data**

Separate Delta tables:

- `bronze_alpaca_bars`
- `bronze_yfinance_bars`

Responsibilities:

- Preserve source observations.
- Capture ingestion metadata.
- Retain provider-specific fields.
- Support ingestion retries and historical reprocessing.

**Silver – Standardized Market Data**

Separate Delta tables:

- `silver_alpaca_bars`
- `silver_yfinance_bars`

Responsibilities:

- Standardize column names and data types.
- Normalize timestamps to UTC.
- Apply data quality rules.
- Identify and handle duplicate observations.
- Establish consistent market-data schemas.

Natural key:

`symbol + interval + bar_timestamp`

**Gold – Analytical Data Mart**

Primary table:

`gold_market_data_comparison`

Responsibilities:

- Align provider observations.
- Calculate price differences.
- Calculate volume differences.
- Identify unmatched observations.
- Provide dashboard-ready analytical data.

The Gold model should preserve the underlying provider values alongside the calculated differences.

### TR-05: Data Comparison Calculations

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

### TR-06: Dashboard Requirements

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
      Python SDK         yfinance
           |               |
           v               v
      BRONZE ALPACA   BRONZE YAHOO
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

---

# 3. EXECUTION

## 3.1 Implementation Plan

Implementation will proceed incrementally, with each milestone validated before moving to the next.

### Phase 1 – Project Foundation

Create the project repository and establish the development environment.

Tasks:

- Create Git repository.
- Initialize Python project using `uv`.
- Configure dependencies and development tools.
- Create Databricks Asset Bundle configuration.
- Establish Unity Catalog catalog/schema.
- Configure Databricks secrets.
- Establish initial Makefile and project documentation.

Deliverable: Deployable project skeleton.

### Phase 2 – Python Data Connectors

Develop independent connectors for each market data provider.

Alpaca connector:

- Authenticate using API credentials.
- Request one-minute historical stock bars.
- Explicitly select the IEX feed.
- Support multiple symbols.
- Handle API pagination and rate limits.
- Normalize returned data.

Yahoo connector:

- Retrieve one-minute historical stock bars.
- Support multiple symbols.
- Handle provider limitations and missing data.
- Normalize returned data.

Both connectors must produce consistent ingestion records.

Deliverable: Tested Python connectors.

### Phase 3 – Bronze Ingestion

Implement independent Databricks ingestion jobs.

Tasks:

- Package connector code as a Python wheel.
- Create Alpaca ingestion job.
- Create Yahoo ingestion job.
- Write provider-specific data to Bronze Delta tables.
- Capture ingestion run IDs and timestamps.
- Support repeatable ingestion.

Deliverable: Persisted raw provider data.

### Phase 4 – Silver Transformations

Implement standardized transformations using Lakeflow Declarative Pipelines.

Tasks:

- Read Bronze Delta tables.
- Standardize schemas.
- Normalize timestamps.
- Apply data quality rules.
- Handle duplicates.
- Identify missing and invalid observations.
- Maintain standardized provider-level datasets.

Deliverable: Queryable Silver Delta tables.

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

Deliverable: Functional multi-tab dashboard.

### Phase 7 – Deployment and Operationalization

Tasks:

- Deploy jobs and pipelines using Databricks Asset Bundles.
- Configure job schedules.
- Validate ingestion recovery.
- Implement operational logging.
- Document deployment and execution procedures.

Deliverable: Operational development environment and documented runbook.

## 3.2 Implementation Data Flows

The execution model will initially use scheduled batch ingestion.

**Alpaca ingestion flow**

```text
Alpaca Historical API
        |
        v
Python Connector
        |
        v
Normalize Response
        |
        v
Bronze Delta Table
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
yfinance Connector
        |
        v
Normalize Response
        |
        v
Bronze Delta Table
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
| Python environment | uv |
| Python version | 3.12 |
| Code quality | Ruff |
| Unit testing | pytest |
| Build automation | Make |
| Market data – Alpaca | alpaca-py |
| Market data – Yahoo | yfinance |
| Data storage | Delta Lake |
| Data governance | Unity Catalog |
| Data engineering | Lakeflow Declarative Pipelines |
| Orchestration | Databricks Jobs |
| Analytical modeling | dbt-databricks |
| Query engine | Databricks SQL |
| Dashboard | Streamlit |
| Deployment | Databricks Asset Bundles |

## 3.4 Proposed Repository Structure

```text
market-data-provider-comparison/
│
├── src/
│   └── market_data/
│       ├── connectors/
│       │   ├── alpaca.py
│       │   └── yahoo.py
│       ├── ingestion/
│       │   ├── alpaca_bars.py
│       │   └── yahoo_bars.py
│       └── common/
│           ├── config.py
│           ├── schemas.py
│           └── logging.py
│
├── pipelines/
│   ├── bronze/
│   └── silver/
│
├── dbt/
│   └── market_data/
│       ├── models/
│       │   ├── staging/
│       │   └── marts/
│       └── dbt_project.yml
│
├── app/
│   ├── Home.py
│   ├── pages/
│   │   ├── market_overview.py
│   │   ├── provider_comparison.py
│   │   └── data_quality.py
│   └── components/
│
├── resources/
│   ├── ingestion_jobs.yml
│   ├── medallion_pipeline.yml
│   └── dbt_job.yml
│
├── tests/
│   ├── unit/
│   └── integration/
│
├── databricks.yml
├── pyproject.toml
├── Makefile
├── README.md
└── .pre-commit-config.yaml
```

## 3.5 Development Environment

Development will initially take place locally using WSL2 and a Python virtual environment managed by `uv`.

Git will serve as the source of truth.

The Databricks development workspace will be used to execute and validate cloud-based jobs, pipelines, dbt models, and SQL queries.

Local development will focus on:

- Connector development.
- Unit testing.
- Code quality.
- Package development.
- Deployment configuration.

Databricks will be responsible for:

- Cloud data ingestion.
- Delta storage.
- Pipeline execution.
- dbt execution.
- SQL analytics.

---

# 4. TESTING

Testing will be performed at three levels: unit, integration, and user acceptance.

## 4.1 Unit Testing

Unit testing will validate individual Python components and transformation logic independently of the Databricks environment.

### Connector Tests

Alpaca:

- API response parsing.
- IEX feed selection.
- Multiple-symbol handling.
- Timestamp conversion.
- Missing response handling.
- API error handling.

Yahoo:

- yfinance response parsing.
- One-minute interval validation.
- Multiple-symbol handling.
- Timestamp conversion.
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

### Expected Outcome

Individual components must pass automated tests before deployment.

Testing should use mocked provider responses wherever practical to avoid dependence on external APIs.

## 4.2 Integration Testing

Integration testing will validate the interaction between components and the Databricks environment.

### Provider Integration

- Verify Alpaca authentication and IEX feed selection.
- Verify Yahoo Finance data retrieval.
- Validate the returned one-minute bar structure.
- Confirm both providers return the configured symbols.

### Bronze Integration

- Verify successful writes to Delta tables.
- Confirm ingestion metadata is populated.
- Validate repeatable ingestion.
- Verify historical records remain available.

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

### Expected Outcome

The complete data flow must execute successfully from provider ingestion through dashboard consumption.

## 4.3 User Acceptance Testing (UAT)

UAT will validate that the completed solution satisfies the business requirements.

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

**Objective:** Validate the entire solution.

Acceptance criteria:

- Both ingestion jobs complete successfully.
- Medallion transformations execute successfully.
- Gold models build successfully.
- Dashboard data refreshes following successful ingestion.
- Operational failures can be identified through logs and job status.

## 4.4 Final Testing Sign-Off

The project will be considered complete when:

1. Both data providers are successfully integrated.
2. Bronze, Silver, and Gold layers are operational.
3. One-minute stock bars are persistently stored and queryable.
4. The provider comparison mart produces validated results.
5. All three dashboard tabs are functional.
6. Unit and integration tests pass.
7. User acceptance criteria are satisfied.
8. Deployment and operational documentation are complete.

---

**END OF PROJECT DESIGN DOCUMENT**
