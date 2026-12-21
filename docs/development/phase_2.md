# Phase 2 — Python Provider Connectors

## Objective

Build reusable Python connectors for Alpaca and Yahoo Finance, package them as a Python wheel, and make them available to Databricks Jobs and supported pipeline workloads.

The connectors retrieve historical market data and return provider-native Pandas DataFrames. They do not normalize data across providers or write to storage.

All application execution and testing take place in Databricks. Development, formatting, package building, and Asset Bundle validation take place locally.

## 1. Create the package and resource structure

Run the following commands from the repository root:

```bash
# Python package
mkdir -p src/market_data_comparison/config
mkdir -p src/market_data_comparison/connectors
mkdir -p src/market_data_comparison/jobs

# Tests
mkdir -p tests/connectors

# Databricks resources
mkdir -p resources/jobs

# Validation notebooks
mkdir -p docs/validation

# Package initialization
touch src/market_data_comparison/config/__init__.py
touch src/market_data_comparison/connectors/__init__.py
touch src/market_data_comparison/jobs/__init__.py

# Provider connectors
touch src/market_data_comparison/connectors/alpaca.py
touch src/market_data_comparison/connectors/yahoo.py

# Databricks ingestion jobs
touch src/market_data_comparison/jobs/alpaca_historical.py

# Connector tests
touch tests/connectors/test_alpaca.py
touch tests/connectors/test_yahoo.py

# Databricks Job resources
touch resources/jobs/alpaca_historical.yml

# Validation notebook
touch docs/validation/phase_2.py
```

The repository's existing `src/market_data_comparison/__init__.py`, `databricks.yml`, `pyproject.toml`, and other project configuration files are retained and updated as needed rather than recreated.

## 2. Create the development catalog and schemas

The project uses separate Unity Catalog catalogs for each deployment environment.

| Environment | Catalog |
|---|---|
| Development | `mdc_dev` |
| QA | `mdc_qa` |
| Production | `mdc_prod` |

The development catalog was created through the Databricks UI using Default Storage.

The three medallion schemas were created using the Databricks CLI:

```bash
databricks schemas create bronze mdc_dev \
  --comment "Bronze landing and raw provider data" \
  --profile MDP

databricks schemas create silver mdc_dev \
  --comment "Standardized market data" \
  --profile MDP

databricks schemas create gold mdc_dev \
  --comment "Consumer-facing market data products" \
  --profile MDP
```

The raw landing Volume was created as a managed Unity Catalog Volume:

```bash
databricks volumes create mdc_dev bronze raw_market_data MANAGED \
  --comment "Raw provider market data landing files" \
  --profile MDP
```

Verify the catalog, schemas, and Volume:

```bash
databricks catalogs list --profile MDP

databricks schemas list mdc_dev --profile MDP

databricks volumes list mdc_dev bronze --profile MDP
```

Repeat the catalog and schema setup for QA and production when those deployment environments are introduced.

## 3. Expected project structure

```text
market-data-comparison/
├── databricks.yml
├── pyproject.toml
├── uv.lock
├── Makefile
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
├── tests/
│   ├── test_smoke.py
│   └── connectors/
│       ├── test_alpaca.py
│       └── test_yahoo.py
│
├── resources/
│   └── jobs/
│       └── alpaca_historical.yml
│
└── docs/
    ├── development/
    │   └── phase_2.md
    └── validation/
        └── phase_2.py
```

## 4. Architecture and implementation decisions

### Provider connectors

- Provider-specific API logic resides in separate connector modules.
- The Alpaca connector explicitly requests the IEX feed and raw adjustments.
- The Yahoo Finance connector retrieves historical one-minute market data.
- Connectors return provider-native Pandas DataFrames.
- Connectors do not standardize column names or calculate analytical fields.
- Connectors do not add ingestion run metadata or write files.
- Authentication and client creation are handled outside the connectors.

### Data ingestion and storage

The downstream ingestion workflow is responsible for:

1. Calling the provider connector.
2. Adding extraction metadata, including `ingestion_run_id` and `ingested_at_utc`.
3. Writing provider-native data to Unity Catalog Volumes.
4. Loading the landed files into provider-specific Bronze Delta tables.

The initial Alpaca landing structure is:

```text
/Volumes/mdc_dev/bronze/raw_market_data/
└── provider=alpaca/
    └── ingestion_run_id=<uuid>/
        └── data.parquet
```

The extraction run ID identifies the provider ingestion operation. It is distinct from future Bronze pipeline execution identifiers and processing timestamps.

The Volume is the raw landing boundary. Additional file lineage and Bronze processing metadata will be introduced when Auto Loader materializes the Bronze Delta tables.

Catalog, schema, and Volume names are runtime parameters rather than hardcoded application paths.

### Medallion architecture

| Layer | Responsibility |
|---|---|
| Unity Catalog Volume | Retain raw provider data files organized by provider and ingestion run |
| Bronze | Persist provider-specific source records in Delta and capture technical ingestion/file lineage |
| Silver | Normalize schemas, standardize timestamps, validate data, and preserve lineage |
| Gold | Calculate provider comparisons and analytical metrics |

Silver will be the first standardized, analyst-queryable layer. The shared market-bar schema will be designed as part of the Silver implementation, not the connector package.

### Python wheel and Databricks deployment

- The Python package is the reusable application component.
- Build the package as a `.whl` artifact.
- Deploy the wheel through Databricks Asset Bundles.
- Define Databricks Jobs as bundle resources.
- Use Python wheel tasks to invoke package entry points.
- Keep orchestration, scheduling, retries, and storage operations in Databricks rather than embedding them in the connectors.
- Use the same application wheel across environments, with environment-specific deployment configuration.

### Configuration and credentials

- Separate shared configuration from provider-specific API logic.
- Pass symbols, historical date ranges, catalog, schema, and Volume as runtime parameters.
- Keep credentials out of source code.
- Retrieve credentials through Databricks secrets at runtime.
- Use the existing `alpaca` secret scope, containing `api_key` and `secret_key`.

### Testing and validation

- Maintain connector tests under `tests/connectors/`.
- Develop test code locally, but execute all tests in Databricks.
- Use mocked provider clients for deterministic connector tests.
- Validate provider request construction, returned fields, timestamp handling, and empty-result behavior.
- Perform separate integration checks against the live provider APIs in Databricks.
- Maintain phase-level validation notebooks under `docs/validation/`.
- Do not use local execution as a substitute for cloud testing.

The Phase 2 validation notebook checks the landed Alpaca Parquet file, including its schema, row count, symbols, extraction metadata, timestamps, OHLCV consistency, and duplicate bar keys.

## 5. Implementation sequence

- [x] Create the package directories, connector modules, job module, tests, and resource directories.
- [x] Create the `mdc_dev` catalog and `bronze`, `silver`, and `gold` schemas.
- [x] Create the `raw_market_data` Volume.
- [x] Configure Alpaca credentials in Databricks secrets.
- [x] Implement the Alpaca IEX connector.
- [x] Implement the Alpaca historical ingestion Job.
- [x] Configure the Alpaca Python wheel entry point in `pyproject.toml`.
- [x] Configure the Databricks Asset Bundle Job resource.
- [x] Build the Python wheel locally.
- [x] Validate and deploy the Asset Bundle.
- [x] Execute the Alpaca ingestion Job in Databricks.
- [x] Verify the landed Parquet data in the Unity Catalog Volume.
- [x] Create and execute the Phase 2 Alpaca landing validation notebook.
- [ ] Implement the Yahoo Finance connector and ingestion workflow.
- [ ] Add connector unit tests and execute them in Databricks.
- [ ] Validate live retrieval from both providers.

## 6. Completion criteria

Phase 2 is complete when:

- Both connectors retrieve historical one-minute market data.
- Both return provider-native DataFrames without cross-provider normalization.
- Provider credentials are supplied securely at runtime.
- The package builds successfully as a Python wheel.
- The wheel is deployed and usable by Databricks workloads.
- Databricks Jobs successfully execute both provider ingestion workflows.
- Provider data is landed in the appropriate Unity Catalog Volumes.
- Automated connector tests pass in Databricks.
- Live retrieval has been validated for the configured symbols.

## 7. Implementation results

### Completed: Alpaca historical ingestion

The Alpaca historical ingestion workflow has been deployed and executed successfully in Databricks.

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

### Remaining work

Yahoo Finance ingestion, automated connector tests, and live retrieval validation remain outstanding. Phase 2 should remain open until these deliverables are completed.
