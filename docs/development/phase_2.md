# Phase 2 — Python Provider Connectors

## Objective

Build reusable Python connectors for Alpaca and Yahoo Finance, package them as a Python wheel, and make them available to Databricks Jobs and supported pipeline workloads.

The connectors retrieve historical market data and return provider-native Pandas DataFrames. They do not normalize data across providers or write to storage.

Development, formatting, package building, and Asset Bundle validation take place locally. Application execution, live provider retrieval, and landing validation take place in Databricks.

## 1. Project structure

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
│           ├── alpaca_historical.py
│           └── yahoo_historical.py
│
├── tests/
│   ├── test_smoke.py
│   └── connectors/
│       ├── test_alpaca.py
│       └── test_yahoo.py
│
├── resources/
│   └── jobs/
│       ├── alpaca_historical.yml
│       └── yahoo_historical.yml
│
└── docs/
    ├── development/
    │   └── phase_2.md
    └── validation/
        └── phase_2.py
```

## 2. Development catalog and schemas

The project uses separate Unity Catalog catalogs for each deployment environment.

| Environment | Catalog |
|---|---|
| Development | `mdc_dev` |
| QA | `mdc_qa` |
| Production | `mdc_prod` |

The development catalog and its three medallion schemas were created in Databricks.

| Schema | Responsibility |
|---|---|
| `bronze` | Raw provider data and landing |
| `silver` | Standardized market data |
| `gold` | Consumer-facing market data products |

The managed Unity Catalog Volume is:

```text
mdc_dev.bronze.raw_market_data
```

Its storage path is:

```text
/Volumes/mdc_dev/bronze/raw_market_data/
```

QA and production catalog setup will be completed when those deployment environments are introduced.

## 3. Architecture and implementation decisions

### Provider connectors

- Provider-specific API logic resides in separate connector modules.
- The Alpaca connector explicitly requests the IEX feed and raw adjustments.
- The Yahoo Finance connector retrieves historical market data.
- Connectors return provider-native Pandas DataFrames.
- Connectors do not standardize column names or calculate analytical fields.
- Connectors do not add ingestion run metadata or write files.
- Authentication and client creation are handled outside the connectors.

### Data ingestion and storage

The downstream ingestion workflow is responsible for:

1. Calling the provider connector.
2. Adding extraction metadata, including `ingestion_run_id` and `ingested_at_utc`.
3. Writing provider-native data to Unity Catalog Volumes.
4. Making landed files available for subsequent Bronze ingestion.

The raw landing structure is organized by provider and ingestion run.

Alpaca:

```text
/Volumes/mdc_dev/bronze/raw_market_data/
└── provider=alpaca/
    └── ingestion_run_id=<uuid>/
        └── data.parquet
```

Yahoo:

```text
/Volumes/mdc_dev/bronze/raw_market_data/
└── provider=yahoo/
    └── ingestion_run_id=<uuid>/
        └── trading_date=2026-12-18/
            └── data.parquet
```

The extraction run ID identifies the provider ingestion operation. It is distinct from future Bronze pipeline execution identifiers and processing timestamps.

The Volume is the raw landing boundary. Additional file lineage and Bronze processing metadata will be introduced when Auto Loader materializes the Bronze Delta tables.

Catalog, schema, and Volume names are runtime parameters rather than hardcoded application paths.

### Medallion architecture

| Layer | Responsibility |
|---|---|
| Unity Catalog Volume | Retain raw provider data files organized by provider and ingestion run |
| Bronze | Persist provider-specific source observations in Delta and capture technical ingestion/file lineage |
| Silver | Normalize schemas, standardize timestamps, classify trading sessions, validate data, and preserve lineage |
| Gold | Calculate provider comparisons and analytical metrics |

Volume and Bronze preserve provider-native observations. Cross-provider normalization, session classification, and business interpretation belong in Silver.

In particular, provider differences in pre-market, regular-session, and after-hours coverage must not be resolved by dropping observations during extraction or landing.

### Python wheel and Databricks deployment

- The Python package is the reusable application component.
- Build the package as a `.whl` artifact.
- Deploy the wheel through Databricks Asset Bundles.
- Define Databricks Jobs as bundle resources.
- Use Python wheel tasks to invoke package entry points.
- Keep orchestration, scheduling, retries, and storage operations in Databricks rather than embedding them in the connectors.
- Use the same application wheel across environments, with environment-specific deployment configuration.

### Configuration and credentials

- Pass symbols, historical date ranges, catalog, schema, and Volume as runtime parameters.
- Keep credentials out of source code.
- Retrieve credentials through Databricks secrets at runtime.
- Use the existing `alpaca` secret scope, containing `api_key` and `secret_key`.

### Testing and validation

- Maintain connector tests under `tests/connectors/`.
- Use mocked provider clients for deterministic connector unit tests.
- Validate provider request construction, returned fields, timestamp handling, and empty-result behavior.
- Perform live provider retrieval and integration validation in Databricks.
- Maintain phase-level validation notebooks under `docs/validation/`.

The connector unit-test suite currently contains 12 connector tests covering both providers. The complete local test suite, including the smoke test, passes all 13 tests.

The Phase 2 Databricks validation notebook validates both providers' landed Parquet data, including readability, expected schemas, row counts, symbols, extraction metadata, and provider-specific record checks.

## 4. Implementation sequence

- [x] Create the Python package and resource structure.
- [x] Create the `mdc_dev` catalog and `bronze`, `silver`, and `gold` schemas.
- [x] Create the `raw_market_data` Volume.
- [x] Configure Alpaca credentials in Databricks secrets.
- [x] Implement the Alpaca IEX connector.
- [x] Implement the Yahoo Finance connector.
- [x] Implement the Alpaca historical ingestion Job.
- [x] Implement the Yahoo historical ingestion Job.
- [x] Configure both Python wheel entry points in `pyproject.toml`.
- [x] Configure both Databricks Asset Bundle Job resources.
- [x] Build the Python wheel locally.
- [x] Validate and deploy the Asset Bundle.
- [x] Execute both provider ingestion Jobs in Databricks.
- [x] Verify both providers' landed Parquet data in the Unity Catalog Volume.
- [x] Implement connector unit tests for both providers.
- [x] Validate live retrieval from both providers.
- [x] Execute the Phase 2 provider landing validation notebook in Databricks.
- [x] Explain the observed provider row-count difference.

## 5. Completion criteria

Phase 2 is complete when:

- Both connectors retrieve historical market data.
- Both return provider-native DataFrames without cross-provider normalization.
- Provider credentials are supplied securely at runtime.
- The package builds successfully as a Python wheel.
- The wheel is deployed and usable by Databricks workloads.
- Databricks Jobs successfully execute both provider ingestion workflows.
- Provider data is landed in the appropriate Unity Catalog Volume.
- Connector unit tests cover both provider connectors.
- Live retrieval and landed data have been validated in Databricks.
- Provider differences in source observations are documented for downstream Silver processing.

## 6. Implementation results

### Alpaca historical ingestion

The Alpaca historical ingestion workflow was deployed and executed successfully in Databricks.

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

### Yahoo Finance historical ingestion

The Yahoo historical ingestion workflow was deployed and executed successfully in Databricks.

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

The project deliberately preserves provider-native observations in Volume and Bronze. Silver will classify observations into pre-market, regular-session, and after-hours categories so that downstream comparisons can apply consistent session filters.

No observations will be discarded or normalized at the raw landing boundary to force equal row counts.

### Connector unit tests

The connector unit tests cover both provider implementations.

| Test suite | Result |
|---|---:|
| Alpaca connector | 7 passed |
| Yahoo connector | 5 passed |
| Smoke test | 1 passed |
| **Total** | **13 passed** |

The complete local check was executed successfully using the project's `uv` environment:

```text
13 passed
```

## 7. Phase 2 status

**Phase 2 is complete.**

Both provider connectors and ingestion workflows are implemented, deployed, and validated. Provider-native observations are preserved in the Unity Catalog Volume, and the known difference in session coverage is documented for Silver-layer treatment.

The next phase can build on these provider-specific landing datasets without introducing premature normalization into the ingestion layer.
