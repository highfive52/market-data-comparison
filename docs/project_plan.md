# Market Data Provider Comparison
## Project Design & Implementation Plan

**Project:** `market-data-comparison`
**Platform:** Databricks Lakehouse
**Primary Technologies:** Python, Delta Lake, Unity Catalog, Auto Loader, Lakeflow Declarative Pipelines, dbt, Databricks SQL, Streamlit, GitHub Actions
**Status:** In Development — Phases 1–3 Complete; Phase 4 Baseline Complete (SCD2 behavioral tests deferred); Phases 5–6 Complete; Phase 7 Partially Complete (CI/CD implemented; workload orchestration pending)

---

# 1. DEFINE

## 1.1 Project Purpose and General Description

The purpose of this project is to develop a Databricks-based market data platform that collects, stores, transforms, and compares one-minute stock market bars from two independent market data providers:

- **Alpaca Markets:** Market data using the IEX exchange feed.
- **Yahoo Finance:** Market data collected through the Python `yfinance` library.

The project implements a Medallion Architecture consisting of Bronze, Silver, and Gold data layers, preceded by raw file landing in Unity Catalog Volumes.

The architecture supports repeatable data ingestion, historical storage, standardized data transformations, and analytical comparisons between providers.

The presentation layer is a locally developed Streamlit application that reads authoritative Gold data from Databricks through an authenticated Databricks SQL connection. Databricks remains responsible for data storage, ingestion, transformations, analytical products, and SQL execution. Streamlit provides the presentation and interactive analysis layer.

Development takes place locally using WSL2, Git, and `uv`. Databricks owns cloud data execution and analytical data products. The Streamlit application runs locally during development and connects to Databricks using service-principal OAuth authentication.

The project demonstrates a practical implementation of a modern Databricks lakehouse, incorporating Python-based ingestion, Unity Catalog, Delta Lake, data engineering pipelines, analytical modeling, testing, dashboard development, multi-environment deployment, and CI/CD.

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
   - Provide a Streamlit application for interactive market-data exploration and provider comparison.
   - Display price and volume information for the configured symbols.
   - Compare price and volume differences between Alpaca and Yahoo Finance.
   - Provide individual-symbol and cross-symbol analytical views.
   - Surface data availability and comparison context to support interpretation of provider differences.

5. **Engineering and Deployment**
   - Implement source-controlled project development.
   - Use Databricks Asset Bundles for deployment and resource management.
   - Use GitHub Actions for automated code quality checks, testing, packaging, dbt validation, and QA deployment.
   - Use Databricks Jobs and Lakeflow for workload execution and orchestration.
   - Execute ingestion, transformations, dbt, and SQL queries in Databricks.
   - Maintain separate development and QA deployment environments.
   - Document the architecture, implementation, deployment, and operational procedures.

## 1.3 High-Level Milestones

| Milestone | Deliverable | Status |
|---|---|---|
| M1 – Project Foundation | Repository, local development environment, Databricks configuration | Complete |
| M2 – Data Connectors | Alpaca and Yahoo Finance connectors and historical landing workflows | Complete |
| M3 – Bronze Layer | Provider-specific Bronze Delta tables | Complete |
| M4 – Silver Layer | Unified standardized, quality-checked, SCD2 market data | Baseline complete; behavioral tests deferred |
| M5 – Gold Layer | Consumer-facing current market-bar table built with dbt | Complete |
| M6 – Market Data Comparison Dashboard | Streamlit application consuming Databricks Gold data | Complete |
| M7 – Orchestration and Operationalization | CI/CD, workload orchestration, scheduling, and operational documentation | Partially complete |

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
- Data availability and comparison context.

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

Provider-specific session coverage must be preserved in raw landing and Bronze. Session classification and comparison-specific filtering occur downstream in Silver and Gold or in analytical queries.

Provider observations must not be discarded during extraction or raw landing merely to force equivalent row counts.

## 2.2 Technical Requirements

### TR-01: Development Environment

Local development uses:

- Python 3.12.
- `uv` for Python dependency and project management.
- Git and GitHub for source control.
- Make for common development commands.
- Ruff for linting and formatting.
- pytest for automated testing.
- GitHub Actions for continuous integration and deployment workflows.

The local environment is used for source code development, dependency management, code quality checks, packaging, deployment preparation, Git operations, and local Streamlit development.

Databricks is the execution environment for ingestion, data processing, dbt builds, and SQL queries against authoritative data.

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

| Environment | Catalog | Status |
|---|---|---|
| Development | `mdc_dev` | Implemented |
| QA | `mdc_qa` | Provisioned and deployed |
| Production | `mdc_prod` | Reserved for future use |

Each environment uses three schemas:

| Schema | Responsibility |
|---|---|
| `bronze` | Provider-specific Bronze data and raw landing Volume |
| `silver` | Unified standardized and validated provider observations |
| `gold` | Consumer-facing analytical products |

The development and QA catalogs, schemas, and required deployment resources have been provisioned.

Production remains a planned environment and is not part of the current deployment workflow.

Environment-specific configuration is managed through Databricks Asset Bundles.

The current deployment approach is:

- **Development:** Manual Databricks Asset Bundle validation and deployment using the developer's Databricks identity.
- **QA:** Automated deployment through GitHub Actions after a successful promotion to the `qa` branch.
- **Production:** Reserved for a future promotion and deployment workflow.

QA deployment uses a dedicated service principal with permissions scoped to the QA environment. The QA deployment identity is separate from the developer's Databricks identity and is not granted development-catalog access.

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

Current development landing location:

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

Primary development table:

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

**Gold – Consumer-Facing Analytical Data**

Implemented primary development table:

`mdc_dev.gold.gold_market_bars`

Source:

`mdc_dev.silver.silver_market_bars`

Responsibilities:

- Select only current Silver SCD2 records.
- Expose a consumer-facing market-bar contract.
- Retain provider identity, symbol, interval, UTC timestamp, trading context, OHLCV, and meaningful provider-specific market attributes.
- Exclude SCD2 implementation fields, ingestion lineage, processing metadata, source-file metadata, and internal quality-processing fields.
- Provide a stable analytical source for Databricks SQL and the Streamlit application.

The Gold business key is:

`provider + symbol + bar_interval + bar_timestamp_utc`

The initial Gold implementation is a direct Silver-to-Gold transformation. No persisted staging passthrough model is required.

dbt develops and tests the transformation locally, while Databricks executes the dbt project and owns the resulting Gold table.

Cross-provider comparison calculations are initially implemented as Databricks SQL query logic consumed by the dashboard. A separate dbt comparison model may be introduced later if those calculations become a reusable analytical product.

Gold does not filter current records using `is_valid` in the initial implementation.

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

Yahoo Finance serves as the percentage-difference baseline for the initial provider comparison dashboard.

Percentage differences are calculated as:

`((Alpaca Value - Yahoo Value) / Yahoo Value) * 100`

Calculations initially include:

- Close price percentage difference.
- Trading volume percentage difference.

Provider observations are aligned using:

`symbol + bar_interval + bar_timestamp_utc`

Only matching timestamps are included in matched-observation percentage calculations.

When the Yahoo baseline is zero or null, the percentage difference is null.

The dashboard distinguishes matched observations from observations available in only one provider. Unmatched observations are not silently converted to zero or treated as valid percentage comparisons.

Comparisons account for trading-session classification. Differences in provider coverage are expected and should be visible rather than treated automatically as ingestion failures.

The dashboard also compares provider bar-to-bar returns and displays return spreads in percentage points.

### TR-08: Dashboard Requirements

The project uses a locally developed Streamlit application to consume analytical data products from Databricks Gold.

The application connects to Databricks SQL using service-principal OAuth authentication.

Databricks remains responsible for ingestion, transformation, storage, and analytical data products. Streamlit provides the presentation and interactive analysis layer.

The implementation includes four views.

**Dashboard 1 – Connection Status**

Purpose: Validate application connectivity and provide visibility into the available Gold data.

Implemented capabilities:

- Validate Databricks configuration.
- Establish authenticated SQL connectivity.
- Report Gold table availability.
- Display available records, providers, and symbols.

**Dashboard 2 – Market Data Explorer**

Purpose: Explore historical market prices and trading volume.

Implemented capabilities:

- Symbol selection.
- Provider selection.
- Separate Yahoo Finance and Alpaca candlestick charts.
- Volume bars displayed alongside price charts.
- Consistent chart presentation for provider comparison.

**Dashboard 3 – Provider Comparison**

Purpose: Evaluate differences between Yahoo Finance and Alpaca observations for an individual symbol.

Implemented capabilities:

- Symbol, interval, and trading-session filtering.
- Match observations using symbol and canonical UTC bar timestamp.
- Identify matched and unmatched observations.
- Calculate closing-price differences.
- Compare provider bar-to-bar returns.
- Display return spreads in percentage points.
- Provide price-difference and return-distribution visualizations.
- Display detailed matched and unmatched observations.

**Dashboard 4 – Cross-Symbol Analysis**

Purpose: Identify provider discrepancy patterns across multiple symbols.

Implemented capabilities:

- Multi-symbol selection.
- Interval and trading-session filtering.
- Calculate average and maximum absolute price differences.
- Calculate average and maximum absolute return spreads.
- Calculate return correlation.
- Measure the percentage of observations within a defined return-spread threshold.
- Display horizontal bar charts for provider disagreement and return agreement.
- Display return-spread distributions using box plots.
- Display timestamp-level return spreads using a cross-symbol heatmap.

**Data access and ownership**

- Read from the environment-specific Gold table, such as `mdc_dev.gold.gold_market_bars`.
- Use Databricks SQL for query execution.
- Use service-principal OAuth for application authentication.
- Keep application configuration and credentials outside source control.
- Keep data transformations and persistent analytical products within Databricks.
- Treat Streamlit as a consumer of Gold rather than an independent transformation or persistence layer.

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
              dbt / GOLD
                    |
                    v
          DATABRICKS SQL WAREHOUSE
                    |
             SERVICE PRINCIPAL
                OAuth Access
                    |
                    v
          LOCAL STREAMLIT APPLICATION
             /                 \
     Market Data Explorer   Provider Comparison
                                  |
                                  v
                          Cross-Symbol Analysis
```

The two ingestion processes operate independently and converge in the unified Silver layer.

Databricks remains the system of record and executes data processing and SQL queries. The Streamlit application runs locally during development and consumes Gold data through an authenticated Databricks SQL connection.

Environment promotion and deployment are managed through Databricks Asset Bundles and GitHub Actions. CI validates code and configuration, while the QA deployment workflow deploys the bundle after a successful promotion to the `qa` branch.

---

# 3. EXECUTION

## 3.1 Implementation Plan

Implementation proceeds incrementally, with each data-platform phase deployed and validated in the Databricks development environment before moving to the next.

Local development produces source-controlled code and deployment artifacts. Databricks executes ingestion, transformation, dbt, and SQL workloads. The local Streamlit application consumes Databricks-hosted Gold data.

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

**Status: Baseline Complete; SCD2 Behavioral Tests Deferred**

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

Controlled tests for exact-repeat and changed-observation behavior remain deferred. The initial validation establishes the table contract and baseline state but does not establish the complete SCD2 change-handling behavior.

### Phase 5 – Gold Analytics with dbt

Develop and deploy the consumer-facing Gold market-bar model using dbt.

Tasks:

- Configure a local dbt development environment isolated from application dependencies.
- Configure dbt Databricks connectivity.
- Build `gold_market_bars` from current Silver records only (`__END_AT IS NULL`).
- Define and enforce the Gold consumer-facing schema.
- Exclude Silver SCD2 implementation fields and operational/ingestion lineage from Gold.
- Implement dbt schema, uniqueness, non-null, and provider/symbol coverage tests.
- Deploy a Databricks Job to execute the dbt build.
- Validate Gold against current Silver records in Databricks, including record-level parity.

Deliverable: Validated `mdc_dev.gold.gold_market_bars` table managed through dbt and executed by Databricks.

**Status: Complete**

Validation results:

- Databricks dbt build: 8/8 resources passed (one model and seven tests).
- dbt data tests: 7/7 passed.
- Databricks Phase 5 validation notebook: 13/13 checks passed.
- Current Silver records: 6,296.
- Gold records: 6,296.
- Record-level comparison found no missing, additional, or altered Gold contract records.

### Phase 6 – Market Data Comparison Dashboard

Develop a Streamlit application that consumes the Databricks Gold market-bar table and provides interactive market-data exploration and provider comparison.

Tasks:

- Validate local Streamlit connectivity to Databricks.
- Configure Databricks SQL service-principal OAuth authentication.
- Implement centralized connection and data-access modules.
- Build a connection-status page.
- Build the Market Data Explorer with separate Yahoo and Alpaca candlestick and volume charts.
- Build individual-symbol Provider Comparison.
- Match observations using symbol and canonical UTC timestamps.
- Calculate price differences and bar-to-bar return spreads.
- Identify matched and unmatched observations.
- Build Cross-Symbol Analysis with multi-symbol filtering.
- Visualize average provider disagreement and return agreement.
- Display return-spread distributions and timestamp-level heatmaps.
- Validate application behavior against Databricks Gold data.

Deliverable: A functional Streamlit application that securely consumes Databricks Gold data and provides interactive market exploration and cross-provider analysis.

**Status: Complete**

The application successfully connects to `mdc_dev.gold.gold_market_bars` using a Databricks service principal.

The implementation includes:

- Connection Status.
- Market Data Explorer.
- Provider Comparison.
- Cross-Symbol Analysis.

The application uses Databricks SQL for data access. Databricks remains the owner of the underlying analytical data products.

Time-of-day discrepancy analysis and explicit consecutive-bar validation are deferred enhancements.

### Phase 7 – Orchestration and Operationalization

Implement repeatable deployment, workload orchestration, and operational workflows.

The phase is divided into two related workstreams:

**Workstream A – CI/CD and Environment Promotion**

Tasks:

- Establish GitHub Actions CI workflows.
- Run Python linting, formatting, and automated tests.
- Build the Python wheel.
- Validate dbt project configuration for supported environments.
- Configure environment-aware Databricks Asset Bundles.
- Configure separate development and QA catalogs.
- Establish a QA-specific service principal and authentication.
- Configure GitHub Environment secrets and variables.
- Automate QA bundle deployment following promotion to the `qa` branch.
- Validate the automated deployment and deployed resources.

**Status: Implemented**

The current workflow provides:

- Automated Python quality checks and tests.
- Python wheel packaging.
- dbt parsing for development and QA targets.
- Databricks Asset Bundle validation and deployment to QA.
- GitHub Environment-based QA authentication.
- QA deployment restricted to successful pushes to the `qa` branch after required CI jobs pass.

Development deployment remains manual. This is an intentional current scope decision rather than an unfinished deployment requirement.

**Workstream B – Databricks Workload Orchestration and Operations**

Tasks:

- Orchestrate ingestion, Bronze, Silver, and Gold workloads using Databricks Jobs and Lakeflow.
- Configure job dependencies and execution order.
- Configure job schedules.
- Implement retry and recovery behavior.
- Establish operational logging and monitoring.
- Configure repeatable Databricks-based test execution.
- Validate ingestion recovery and reprocessing.
- Document deployment and execution procedures.
- Establish an operational runbook.

**Status: Pending**

Deliverable: An operational development environment with documented workload execution, recovery, and monitoring procedures.

Overall Phase 7 status: **Partially Complete.** CI/CD and QA deployment automation are implemented; workload orchestration and operationalization remain outstanding.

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
Gold Market Bars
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
Gold Market Bars
```

**Analytics flow**

```text
Gold Delta Tables
        |
        v
Databricks SQL Warehouse
        |
        v
Service Principal OAuth
        |
        v
Streamlit Application
        |
        +-- Connection Status
        |
        +-- Market Data Explorer
        |
        +-- Provider Comparison
        |
        +-- Cross-Symbol Analysis
```

Streamlit retrieves and visualizes analytical data. Data transformations and persistent analytical products remain managed by Databricks.

The current CI/CD promotion flow is:

```text
Feature Branch
      |
      v
Pull Request to dev
      |
      v
GitHub Actions CI
      |
      v
Merge to dev
      |
      v
Manual Databricks Development Deployment
      |
      v
Development Validation
      |
      v
Promotion Pull Request: dev -> qa
      |
      v
GitHub Actions CI
      |
      v
Merge to qa
      |
      v
Automated Databricks QA Bundle Deployment
      |
      v
QA Validation
```

The workflow separates code validation from environment deployment.

CI runs on pull requests and pushes to the configured development and QA branches. The QA deployment job runs only on a push to the `qa` branch and only after the Python and dbt CI jobs succeed.

Development deployment remains manual. QA deployment is automated through a dedicated GitHub Environment and QA service principal.

Continuous streaming ingestion may be introduced as a future enhancement after the batch implementation and operational workflows are validated.

A dedicated data-quality dashboard remains outside the initial dashboard scope. Data-quality indicators may be added to the primary views when they directly support interpretation of market data.

## 3.3 Selected Tools and Technologies

| Area | Selected Technology |
|---|---|
| Source control | Git / GitHub |
| CI/CD | GitHub Actions |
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
| Authentication | Databricks OAuth, including QA OAuth M2M |
| Test execution | Local pytest/Ruff for development; Databricks Jobs and notebooks for cloud validation |

## 3.4 Repository Structure

The repository is organized around provider connectors, ingestion Jobs, Lakeflow pipelines, dbt models, validation notebooks, deployment resources, CI workflows, and the Streamlit application.

```text
market-data-comparison/
├── .github/
│   └── workflows/
│       └── ci.yml
│
├── dbt/
│   └── market_data_comparison/
│       ├── models/
│       │   └── gold/
│       │       ├── gold_market_bars.sql
│       │       └── schema.yml
│       └── tests/
│           ├── gold_market_bars_unique_grain.sql
│           ├── gold_market_bars_schema_contract.sql
│           └── gold_market_bars_provider_symbol_coverage.sql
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
├── notebooks/
│   └── validation/
│       ├── phase_2.py
│       ├── phase_3.py
│       ├── phase_4.py
│       └── phase_5.py
│
├── docs/
│   ├── development/
│   │   ├── phase_2.md
│   │   ├── phase_3.md
│   │   ├── phase_4.md
│   │   ├── phase_5.md
│   │   └── phase_7.md
│   ├── architecture.md
│   └── project_plan.md
│
├── databricks.yml
├── pyproject.toml
├── uv.lock
├── Makefile
└── README.md
```

The repository may also contain a Streamlit application directory and its own dependency/configuration files, reflecting the implemented application.

The `tests/` directory contains test source code. Local pytest and Ruff checks are part of CI. Databricks Jobs and notebooks provide cloud data-platform validation.

The repository structure is illustrative; actual implementation files remain the source of truth for the current layout.

## 3.5 Development and Execution Environment

Development takes place locally using WSL2 and Ubuntu, with Python dependencies managed by `uv`.

Git and GitHub serve as the source-control and collaboration foundation.

The local environment is used for:

- Writing and editing Python code.
- Managing dependencies.
- Maintaining project configuration.
- Running Ruff linting and formatting.
- Running pytest.
- Building Python wheels.
- Managing Git branches and commits.
- Validating Databricks Asset Bundle configuration.
- Developing and running the Streamlit application.
- Developing and validating dbt project code.

GitHub Actions provides automated CI for:

- Python quality checks.
- Python tests.
- Wheel packaging.
- dbt project parsing for development and QA targets.

GitHub Actions also deploys the QA Databricks Asset Bundle after a successful promotion to the `qa` branch.

Databricks is the execution environment for:

- Provider ingestion Jobs.
- Unity Catalog Volume and Delta table storage.
- Auto Loader and Lakeflow pipeline execution.
- dbt execution and testing.
- Databricks SQL query execution.
- Data-platform integration and validation workloads.

The Streamlit application runs locally during development and queries Databricks through an authenticated SQL connection. Application credentials and configuration are maintained outside source control.

---

# 4. TESTING

Testing is performed at three levels: unit, integration, and user acceptance.

Local pytest and Ruff checks provide rapid development feedback. GitHub Actions automates applicable code-level checks. Databricks Jobs and notebooks validate cloud ingestion, transformation, dbt execution, and data contracts.

The Streamlit application is tested from the local WSL2 development environment against Databricks-hosted data.

## 4.1 Unit Testing

Unit testing validates individual Python components and transformation logic.

Test code is developed locally and maintained in Git. Local pytest execution is part of the CI workflow.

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

- Verify current-record filtering.
- Confirm the Gold consumer-facing schema.
- Validate provider and symbol coverage.
- Execute dbt model and data quality tests.
- Confirm current Silver-to-Gold record parity.
- Validate matched and unmatched provider observations in comparison queries.
- Validate percentage and return-spread calculations.

### Dashboard Integration

- Verify authenticated connectivity from the local WSL2 environment to the Databricks SQL warehouse.
- Verify Unity Catalog read permissions for the environment-specific Gold table.
- Compare results returned locally with the same query executed in Databricks.
- Validate parameterized filters and query behavior.
- Confirm the application does not require a separately maintained local copy of Gold data.
- Validate all four Streamlit views.

### CI/CD and Environment Integration

- Verify GitHub Actions executes Python checks and tests.
- Verify the Python wheel builds successfully.
- Verify dbt parsing for development and QA targets.
- Verify Databricks Asset Bundle validation for QA.
- Verify QA OAuth M2M authentication using the dedicated service principal.
- Verify QA deployment occurs only on pushes to the `qa` branch after required CI jobs pass.
- Verify deployment does not execute ingestion, pipeline, or dbt workloads as a side effect.
- Validate deployed QA resources and data products separately.

Data-platform integration tests execute in Databricks using deployed resources and appropriate compute. Local Streamlit connectivity and UI integration tests execute from WSL2 against the Databricks SQL warehouse.

## 4.3 User Acceptance Testing (UAT)

UAT validates the Databricks data platform and the implemented dashboard experience. Data processing and SQL queries execute in Databricks. The Streamlit interface is exercised from the local development environment against Databricks-hosted Gold data.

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

### UAT-03: Streamlit Connectivity and Market Data Explorer

**Objective:** Confirm that the Streamlit application securely accesses Databricks Gold and displays market data correctly.

Acceptance criteria:

- Service-principal OAuth authentication succeeds.
- Gold table data is retrieved successfully.
- Connection status and data availability are displayed.
- Symbol and provider filtering operate correctly.
- Yahoo and Alpaca candlestick and volume charts display the expected observations.

### UAT-04: Provider Comparison

**Objective:** Confirm that provider differences are calculated and displayed correctly.

Acceptance criteria:

- Observations are matched by symbol and UTC timestamp.
- Matched and unmatched observations are identified.
- Price differences are calculated correctly.
- Provider bar-to-bar returns are compared.
- Return spreads are displayed in percentage points.
- Comparison filters operate correctly.

### UAT-05: Cross-Symbol Analysis

**Objective:** Confirm that provider discrepancies can be compared across multiple symbols.

Acceptance criteria:

- Multiple symbols can be selected.
- Summary metrics are calculated by symbol.
- Average disagreement and return agreement charts display correctly.
- Return-spread distributions display correctly.
- Timestamp-level heatmap identifies differences across symbols.
- UTC timestamps are used for matching and local timestamps for presentation.

## 4.4 Test Management and Results

Databricks is the authoritative environment for cloud data-platform validation. Local checks remain appropriate for Python unit tests, code quality, and Streamlit UI/connectivity tests.

The testing workflow:

1. Maintains test source code in the Git repository.
2. Runs local pytest and Ruff checks during development.
3. Executes automated Python checks and tests through GitHub Actions.
4. Builds the Python wheel through CI.
5. Validates dbt project configuration for supported deployment targets.
6. Deploys data-platform code and required dependencies to Databricks.
7. Executes pipeline, dbt, and data-contract validation using Databricks compute.
8. Executes local Streamlit connectivity and UI checks against Databricks.
9. Captures execution status, test results, and logs in the appropriate environment.
10. Investigates failures through local code changes and reruns affected tests.
11. Retains test execution evidence for milestone validation.

Dedicated test jobs or tasks should be introduced where they provide value and can be integrated into the broader orchestration workflow.

## 4.5 Final Testing Sign-Off

The project will be considered complete when:

1. Both data providers are successfully integrated.
2. Bronze, Silver, and Gold layers are operational.
3. One-minute stock bars are persistently stored and queryable.
4. SCD2 exact-repeat and correction behavior is validated.
5. Provider-comparison calculations are validated against matched Gold observations.
6. All four Streamlit views are functional.
7. Local-to-Databricks access is authenticated, permissioned, and documented.
8. Unit and integration tests pass in the applicable execution environments.
9. User acceptance criteria are satisfied.
10. Deployment and operational documentation are complete.
11. Workload orchestration, scheduling, and operational recovery procedures are validated.
12. Environment promotion and deployment procedures are documented and repeatable.

---

# 5. CURRENT IMPLEMENTATION STATUS

## 5.1 Phase 1 — Project Foundation

**Status: Complete**

The following foundation has been established:

- Git repository and local WSL2 development environment.
- Python project managed by `uv`.
- Python 3.12 configuration.
- Ruff linting and formatting.
- pytest configuration.
- Makefile development commands.
- Databricks CLI profile configuration.
- Databricks Asset Bundle configuration.
- Development catalog `mdc_dev`.
- Development Bronze, Silver, and Gold schemas.
- Managed Volume `mdc_dev.bronze.raw_market_data`.
- Databricks secrets infrastructure.
- Separate QA catalog and deployment environment.
- GitHub repository and branch-based development workflow.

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

`notebooks/validation/phase_3.py`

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

**Status: Baseline Complete; SCD2 Behavioral Tests Deferred**

The Silver implementation combines both provider-specific Bronze sources into a unified standardized market-data table.

### Silver target

```text
mdc_dev.silver.silver_market_bars
```

### Standardization

The Silver pipeline:

- Reads Alpaca and Yahoo Bronze tables.
- Projects provider-specific fields into a common schema.
- Retains meaningful provider-specific attributes.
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

`notebooks/validation/phase_4.py`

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

Controlled tests remain deferred:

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

## 5.5 Phase 5 — Gold Analytics with dbt

**Status: Complete**

Phase 5 implemented the consumer-facing Gold market-bar table using dbt. The dbt project is developed locally, while the Databricks Job executes the build and creates the authoritative Gold table in Databricks.

### Gold target and source

```text
Target: mdc_dev.gold.gold_market_bars
Source: mdc_dev.silver.silver_market_bars
```

The model selects current Silver SCD2 records only:

```sql
WHERE __END_AT IS NULL
```

### Gold grain and contract

The Gold grain is:

```text
provider + symbol + bar_interval + bar_timestamp_utc
```

The 19-column consumer-facing contract is:

1. `provider`
2. `symbol`
3. `bar_interval`
4. `bar_timestamp_utc`
5. `trading_date`
6. `trading_session`
7. `local_timestamp`
8. `open`
9. `high`
10. `low`
11. `close`
12. `volume`
13. `trade_count`
14. `vwap`
15. `adj_close`
16. `dividends`
17. `stock_splits`
18. `provider_feed`
19. `adjustment`

Gold intentionally excludes SCD2 implementation fields (`__START_AT`, `__END_AT`), extraction and processing timestamps/identifiers, job-run metadata, source-file metadata, rescued-data fields, and internal data-quality processing fields. The initial Gold model does not filter current records using `is_valid`.

The model is a direct Silver-to-Gold transformation. No persisted staging passthrough model or separate comparison mart was introduced. Cross-provider calculations remain dashboard-query logic initially and may be promoted to dbt only if they become reusable analytical products.

### dbt implementation and execution

- dbt project: `dbt/market_data_comparison/`.
- Gold model: `models/gold/gold_market_bars.sql`.
- Schema tests: `models/gold/schema.yml`.
- Singular tests:
  - `tests/gold_market_bars_unique_grain.sql`
  - `tests/gold_market_bars_schema_contract.sql`
  - `tests/gold_market_bars_provider_symbol_coverage.sql`
- Databricks Job: `[dev] MDC - Gold dbt Build`.
- Job command: `dbt build --select gold_market_bars`.
- dbt Core: 1.12.8.
- dbt Databricks adapter: 1.13.2.

The dbt CLI environment is isolated from the root application dependencies to avoid incompatible Databricks SDK constraints between the application and dbt adapter environments. The Databricks Job uses a serverless dbt environment and executes the build against catalog `mdc_dev`, schema `gold`, and the configured SQL warehouse.

### Databricks dbt build results

The Databricks Job completed successfully:

```text
Found 1 model, 7 data tests
1 model created successfully
7 data tests passed
PASS=8 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=8
```

This is cloud execution evidence: the model was materialized and all seven dbt tests passed in the Databricks Job.

### Phase 5 validation notebook

Validation notebook:

`notebooks/validation/phase_5.py`

The notebook completed all 13 checks:

| Validation area | Result |
|---|---|
| Silver source table exists | PASS |
| Gold target table exists | PASS |
| Silver source contains required columns | PASS |
| Gold contains all contract columns | PASS |
| Gold contains only contract columns | PASS |
| Gold excludes operational and SCD2 metadata | PASS |
| Current Silver and Gold total row counts match | PASS |
| Current Silver and Gold row counts match by provider | PASS |
| Gold business-key columns are non-null | PASS |
| Gold business key is unique | PASS |
| Gold preserves provider and symbol coverage | PASS |
| Every current Silver contract record exists in Gold | PASS |
| Gold contains no additional or altered contract records | PASS |

### Validated data parity

| Provider | Current Silver rows | Gold rows |
|---|---:|---:|
| Alpaca | 3,176 | 3,176 |
| Yahoo Finance | 3,120 | 3,120 |
| **Total** | **6,296** | **6,296** |

The final two notebook checks compare the record sets in both directions. They confirm there are no current Silver records missing from Gold and no additional or altered Gold contract records. This validates record-level parity, not merely matching aggregate row counts.

### Phase 5 completion evidence

- [x] Gold table created and managed by dbt.
- [x] Gold filters to current Silver SCD2 records.
- [x] Consumer-facing 19-column schema validated.
- [x] Operational, lineage, and SCD2 metadata excluded from Gold.
- [x] Seven dbt tests passed in the Databricks Job.
- [x] Databricks dbt build completed: 8/8 resources passed.
- [x] Phase 5 Databricks validation notebook completed: 13/13 checks passed.
- [x] Current Silver-to-Gold row parity confirmed: 6,296 records.
- [x] Bidirectional record-level parity confirmed.

**Phase 5 result: Complete.** The Gold table is the stable analytical source for the dashboard application.

## 5.6 Phase 6 — Market Data Comparison Dashboard

**Status: Complete**

Phase 6 implemented a locally developed Streamlit application that securely consumes the authoritative Gold market-bar table from Databricks.

### Data access and authentication

The application connects to Databricks SQL using service-principal OAuth authentication.

The implementation validates:

- Databricks host and warehouse configuration.
- Authenticated SQL connectivity.
- Required Unity Catalog permissions.
- Availability of the Gold table.
- Retrieval of provider, symbol, and market-bar data.

The application does not maintain an independent local copy of Gold data. Databricks remains the system of record.

### Implemented views

**Connection Status**

Provides connection and data-availability information.

**Market Data Explorer**

Provides symbol and provider filtering, separate provider candlestick charts, and volume visualization.

**Provider Comparison**

Matches provider observations and presents price differences, bar-to-bar returns, return spreads, and matched/unmatched observations.

**Cross-Symbol Analysis**

Supports multi-symbol analysis of provider disagreement, return correlation, return-spread distributions, and timestamp-level differences.

### Phase 6 result

The local Streamlit application successfully connects to `mdc_dev.gold.gold_market_bars` using service-principal OAuth.

All four views are implemented. Databricks SQL performs query execution, while Streamlit provides the interactive presentation layer.

Time-of-day discrepancy analysis and explicit consecutive-bar validation remain potential enhancements rather than blockers to Phase 6 completion.

## 5.7 Phase 7 — CI/CD and Operationalization

**Status: CI/CD Implemented; Workload Orchestration Pending**

Phase 7 has delivered environment-aware deployment and automated QA deployment through GitHub Actions. Broader workload orchestration and operationalization remain outstanding.

### Environment configuration

The project uses separate Unity Catalog catalogs:

- `mdc_dev`
- `mdc_qa`

The production catalog `mdc_prod` is reserved for future use.

Databricks Asset Bundles provide environment-specific configuration for catalog, target, workspace deployment path, and related resources.

Development deployment remains manual using the developer's Databricks identity.

QA deployment uses a dedicated service principal with QA-scoped permissions.

### Continuous integration

The GitHub Actions workflow is maintained at:

`.github/workflows/ci.yml`

The workflow runs for pull requests and pushes to the configured `dev` and `qa` branches.

The Python CI job:

- Sets up Python 3.12 and `uv`.
- Installs locked project dependencies.
- Runs Ruff linting.
- Checks formatting.
- Runs pytest.
- Builds the Python wheel.

The dbt CI job:

- Installs dbt Core and the Databricks adapter.
- Creates a temporary dbt profile using GitHub configuration.
- Parses the dbt project for the development target.
- Parses the dbt project for the QA target.

The dbt CI job validates project configuration. It does not execute dbt models against Databricks.

### Continuous deployment to QA

The QA deployment job:

- Runs only for pushes to the `qa` branch.
- Waits for the Python and dbt CI jobs to pass.
- Uses the GitHub `qa` Environment.
- Authenticates using the dedicated QA service principal and OAuth M2M.
- Validates the QA Databricks Asset Bundle.
- Deploys the QA bundle.

The workflow does not automatically deploy on pull requests. It also does not execute ingestion Jobs, Lakeflow pipelines, or dbt builds as part of the bundle deployment.

### Promotion strategy

```text
Feature Branch
      |
      v
Pull Request to dev
      |
      v
CI Validation
      |
      v
Merge to dev
      |
      v
Manual Dev Deployment
      |
      v
Dev Validation
      |
      v
Promotion Pull Request: dev -> qa
      |
      v
CI Validation
      |
      v
Merge to qa
      |
      v
Automated QA Deployment
      |
      v
QA Validation
```

This separates code validation, deployment, and data-platform execution.

### Automated QA deployment results

The first automated QA deployment completed successfully after promotion from `dev` to `qa`.

The GitHub Actions deployment run:

`https://github.com/highfive52/market-data-comparison/actions/runs/51437629621`

The deployment confirmed:

- QA service-principal authentication succeeded.
- `databricks bundle validate -t qa` completed successfully.
- `databricks bundle deploy -t qa` completed successfully.
- The Python wheel was built and uploaded.
- Bundle files were uploaded to the QA workspace deployment path.
- Databricks reported seven resources unchanged.

Deployment output:

```text
Building default...
Uploading dist/market_data_comparison-0.1.0-py3-none-any.whl...
Uploading bundle files to /Workspace/Users/eric.r.dyke@gmail.com/.bundle/market-data-comparison/qa/files...
Files: 66 uploaded, 0 deleted
Resources: 0 created, 0 changed, 0 deleted, 7 unchanged
```

The deployment confirms that GitHub Environment secrets, OAuth M2M authentication, bundle validation, and automated QA deployment work successfully.

The bundle deployment itself does not run data ingestion, Lakeflow pipelines, or dbt. Those workloads and their data products are validated separately.

### QA post-deployment Gold validation

Following the automated deployment, the QA Gold validation confirmed:

| Validation area | Result |
|---|---|
| Silver source table exists | PASS |
| Gold target table exists | PASS |
| Silver source contains required columns | PASS |
| Gold contains all contract columns | PASS |
| Gold contains only contract columns | PASS |
| Gold excludes operational and SCD2 metadata | PASS |
| Current Silver and Gold total row counts match | PASS |
| Current Silver and Gold row counts match by provider | PASS |
| Gold business-key columns are non-null | PASS |
| Gold business key is unique | PASS |
| Gold preserves provider and symbol coverage | PASS |
| Every current Silver contract record exists in Gold | PASS |
| Gold contains no additional or altered contract records | PASS |

Post-deployment QA data validation:

- Current Silver rows: 12,604.
- Gold rows: 12,604.
- Provider count mismatches: 0.
- Null business keys: 0.
- Duplicate business-key groups: 0.
- Current Silver records missing from Gold: 0.
- Additional or altered Gold records: 0.
- Total checks: 13.
- Passed: 13.
- Failed: 0.

This validation demonstrates that the deployed QA data products satisfy the Gold schema and record-level parity contract.

It is separate from the original manual QA validation and the earlier Phase 2–5 development validation. Historical validation results are retained in their respective phase records.

### Remaining Phase 7 work

The following work remains:

- Orchestrate ingestion, Bronze, Silver, and Gold workloads.
- Define workload dependencies and execution order.
- Establish schedules.
- Configure retry and recovery behavior.
- Implement operational monitoring and alerting where appropriate.
- Establish repeatable operational validation workflows.
- Document end-to-end execution and recovery procedures.
- Evaluate production promotion and deployment when a production environment is introduced.

Development deployment automation is intentionally deferred. Manual development deployment remains the current operating model.

### Phase 7 deliverables

- [x] Separate development and QA catalogs.
- [x] Environment-aware Databricks Asset Bundle configuration.
- [x] QA deployment service principal.
- [x] QA-scoped permissions.
- [x] GitHub QA Environment and deployment secrets.
- [x] GitHub Actions Python CI.
- [x] Automated Python tests and code quality checks.
- [x] Python wheel build in CI.
- [x] dbt parsing for development and QA.
- [x] Automated QA deployment after promotion.
- [x] Successful automated QA bundle deployment.
- [x] Post-deployment QA Gold validation: 13/13 passed.
- [x] Development deployment procedure documented as manual.
- [ ] End-to-end workload orchestration.
- [ ] Workload scheduling.
- [ ] Retry and recovery procedures.
- [ ] Operational monitoring and runbook completion.

## 5.8 Subsequent Phases and Deferred Enhancements

| Area | Description | Status |
|---|---|---|
| Phase 4 | SCD2 exact-repeat and correction behavior | Deferred |
| Phase 5 | Gold analytics with dbt | Complete |
| Phase 6 | Streamlit market-data comparison dashboard | Complete |
| Phase 7A | CI/CD and QA deployment automation | Complete |
| Phase 7B | Workload orchestration and operationalization | Pending |
| Production | Production catalog and promotion workflow | Future |
| Streaming | Continuous market-data ingestion | Future |
| Advanced analytics | Additional discrepancy and data-quality analysis | Future |

The Phase 4 baseline is complete, but its SCD2 behavioral tests remain deferred.

The Phase 7 CI/CD workstream is implemented. Workload orchestration and operationalization remain the next major implementation objectives.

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
- Streamlit is the local dashboard presentation layer.
- GitHub Actions manages automated code validation and QA deployment.
- Databricks Asset Bundles manage supported Databricks deployment resources.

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

The intended exact-repeat and correction behavior remains subject to the deferred controlled Phase 4 tests.

### Trading-session awareness

Provider coverage differences are expected and must be represented explicitly. Silver classifies sessions rather than forcing provider datasets to have identical row counts.

### Local interface, Databricks data ownership

The Streamlit interface is developed and run locally during development. It reads the authoritative Gold table through Databricks SQL using authenticated, least-privilege access.

Do not create a second local system of record or copy Gold data to local storage by default.

### Cloud execution

Databricks executes ingestion, transformations, dbt builds, and SQL queries. The local Streamlit interface consumes query results; it does not own or materialize the analytical data platform.

### Incremental implementation

Complete and validate each phase in the development environment before introducing additional architectural complexity or promoting workloads to subsequent environments.

### Environment separation

Use separate Unity Catalog catalogs for development, QA, and production. Keep application code reusable across environments and manage environment-specific configuration through Databricks Asset Bundles.

Use a dedicated QA service principal with permissions restricted to the QA environment.

### CI/CD and deployment separation

Use GitHub Actions to automate code validation, testing, packaging, dbt project validation, and QA deployment.

Keep CI validation distinct from Databricks workload execution.

The current deployment strategy intentionally uses manual development deployment and automated QA deployment following branch promotion.

### Explicit operational ownership

Databricks owns workload execution and data products. GitHub Actions owns the configured CI/CD workflow. Streamlit consumes Gold data and provides the user interface.

Deployment automation does not imply that ingestion, transformation, or analytical workloads have executed successfully. Those workloads require separate execution and validation evidence.

---

# 7. PROJECT COMPLETION CRITERIA

The project will be considered complete when:

- Both market data providers are integrated.
- Historical ingestion is repeatable.
- Provider observations are retained in Unity Catalog Volumes.
- Bronze, Silver, and Gold layers are operational.
- Trading-session classification is implemented.
- Ingestion and transformation lineage is available.
- SCD2 exact-repeat and correction behavior is validated.
- Provider comparisons are calculated and validated.
- The Gold market-bar table is queryable through Databricks SQL.
- The Streamlit application securely connects to Databricks.
- The Connection Status page is functional.
- The Market Data Explorer is functional.
- The Provider Comparison page is functional.
- The Cross-Symbol Analysis page is functional.
- Provider comparison calculations are validated.
- Application and integration tests pass.
- Development and QA environments are independently deployable.
- CI checks and automated QA deployment are operational.
- Workload orchestration and scheduling are implemented and validated.
- Retry, recovery, and operational monitoring procedures are documented.
- User acceptance criteria are satisfied.
- Deployment and operational documentation are complete.

Production deployment, continuous streaming ingestion, and additional analytical enhancements may be pursued as future extensions beyond the initial project completion scope.
