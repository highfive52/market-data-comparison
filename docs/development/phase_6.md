# Phase 6: Market Data Comparison Dashboard

<badge color="success">Complete</badge>

## Objective

Build a Streamlit dashboard that consumes Databricks Gold market data and provides an interactive way to explore and compare market observations from Yahoo Finance and Alpaca.

The dashboard extends the market data platform beyond ingestion and transformation by making the resulting analytical data accessible through a practical consumer application.

The primary objectives were to:

- Establish secure connectivity between Streamlit and Databricks SQL.
- Use the Databricks Gold layer as the dashboard's source of truth.
- Explore historical market bars through interactive visualizations.
- Compare Yahoo Finance and Alpaca observations at matching timestamps.
- Identify differences in provider pricing and bar-to-bar returns.
- Analyze whether provider discrepancies are isolated or exhibit patterns across symbols and time.

## Architecture

The dashboard follows a consumer-oriented architecture.

```text
Yahoo Finance ──┐
                ├── Databricks Data Platform
Alpaca IEX ─────┘            |
                             v
                       Gold Layer
                  gold.gold_market_bars
                             |
                             v
                       Databricks SQL
                             |
                             v
                      Streamlit Dashboard
```

Databricks owns ingestion, transformation, and analytical data products. Streamlit consumes the published Gold data and provides visualization and analysis.

The dashboard does not independently recreate upstream transformations or persist analytical results.

### Technology stack

- Python 3.12
- Streamlit
- Plotly
- Pandas
- Databricks SQL Connector
- Databricks OAuth service-principal authentication
- `uv` for Python dependency and environment management
- Ruff for code quality and linting

## Implementation

### 1. Databricks connectivity

Implemented secure connectivity from Streamlit to the Databricks SQL Warehouse.

Key components:

- `streamlit/connection.py` manages authentication and SQL connectivity.
- `streamlit/data.py` manages Gold data retrieval and caching.
- Service-principal OAuth provides application authentication.
- Environment configuration is maintained outside source control.
- `.env.example` documents the required configuration.

The dashboard queries:

`mdc_dev.gold.gold_market_bars`

The connection implementation also provides configuration validation and connection status reporting.

### 2. Connection Status

Created a dedicated page to validate the Databricks connection and provide visibility into the available Gold data.

The page reports:

- Databricks connectivity.
- Gold table availability.
- Total available market-data observations.
- Provider coverage.
- Available symbols.

This provides a convenient diagnostic page when developing or running the dashboard.

### 3. Market Data Explorer

Created an interactive market-data exploration page.

Features include:

- Symbol selection.
- Provider selection.
- Historical market-bar visualization.
- Separate Yahoo Finance and Alpaca candlestick charts.
- Volume bars displayed alongside price charts.

The two provider charts use a consistent presentation, making it easier to compare price movements and trading volume.

### 4. Provider Comparison

Created a dedicated page for comparing Yahoo Finance and Alpaca observations for an individual symbol.

Comparison filters include:

- Symbol.
- Bar interval.
- Trading session.

Observations are matched using the canonical UTC bar timestamp.

The page identifies:

- Matched observations.
- Yahoo-only observations.
- Alpaca-only observations.
- Provider match rate.

Price comparison includes:

- Closing-price differences.
- Average absolute price difference.
- Maximum absolute price difference.
- Price-difference visualizations.

Returns analysis calculates consecutive bar-to-bar percentage changes for each provider and compares the resulting movements.

Return comparison includes:

- Yahoo and Alpaca returns.
- Relative return differences.
- Return spread in percentage points.
- Return-spread distributions.
- Detailed matched and unmatched observations.

The analysis distinguishes between absolute price differences and differences in price movement. This is useful because two providers can report similar price levels while still showing differences in individual bar returns.

### 5. Cross-Symbol Analysis

Created a separate page to identify provider discrepancy patterns across multiple symbols.

Unlike the individual Provider Comparison page, this page supports selecting multiple symbols simultaneously.

Observations are matched using:

- Symbol.
- Canonical UTC bar timestamp.

The analysis calculates the following metrics for each symbol:

| Metric | Purpose |
|---|---|
| Matched Bars | Number of observations available from both providers |
| Average Absolute Price Difference | Typical closing-price disagreement |
| Maximum Absolute Price Difference | Largest observed closing-price disagreement |
| Average Absolute Return Spread | Typical difference in bar-to-bar returns |
| Maximum Absolute Return Spread | Largest observed return disagreement |
| Return Correlation | Similarity of provider return movements |
| Within ±0.01 pp | Percentage of observations with closely aligned returns |

The page includes three complementary visualization approaches.

**Average Provider Disagreement**

Side-by-side horizontal bar charts display average absolute price differences and average absolute return spreads.

Separate charts are used because price differences and return spreads have different units.

**Return Agreement**

A horizontal bar chart displays the percentage of matched observations within ±0.01 percentage points.

This makes it easier to identify symbols where the providers frequently disagree.

**Return Spread Distribution**

A box plot compares the distribution of return spreads across symbols and highlights potential outliers.

**Cross-Symbol Return Spread Heatmap**

The heatmap displays return spreads by symbol and matching timestamp.

The diverging color scale is centered at zero:

- Red indicates a positive Alpaca return spread.
- Blue indicates a negative Alpaca return spread.
- Stronger colors indicate larger absolute differences.

This visualization helps identify whether discrepancies are persistent throughout a trading session or concentrated around particular periods.

## Validation and Observations

The dashboard was successfully connected to Databricks using the application service principal.

The following functionality was manually validated:

- Databricks SQL connectivity.
- Gold table retrieval.
- Provider and symbol filtering.
- Yahoo and Alpaca candlestick and volume charts.
- Matching observations by symbol and UTC timestamp.
- Price-difference calculations.
- Bar-to-bar return comparisons.
- Cross-symbol metrics and visualizations.
- Heatmap rendering and interpretation.

Initial cross-symbol analysis identified differences in provider agreement across the selected symbols.

AMD exhibited relatively high average price and return disagreement throughout the observed session.

META showed a different pattern, with stronger discrepancies concentrated toward the beginning of the regular trading session.

AAPL exhibited comparatively strong return agreement.

These observations demonstrate the value of analyzing both the magnitude and timing of provider discrepancies. They do not establish which provider is more accurate.

## Architecture and Scope Decisions

### Databricks remains the source of truth

Streamlit is a consumer of Databricks Gold data.

Transformations and analytical data products remain owned by the Databricks platform rather than being independently recreated in the dashboard.

### Separate individual and cross-symbol analysis

The Provider Comparison page retains a single-symbol filter to support detailed investigation.

Cross-Symbol Analysis is implemented as a separate page because its purpose and filtering requirements are different.

### UTC for matching, local time for presentation

Provider observations are matched using canonical UTC timestamps.

Market-local timestamps are used for chart presentation.

This preserves consistent matching while providing an intuitive market-time display.

### Differences do not imply errors

The dashboard identifies differences between provider observations. It does not assume that either provider is inherently correct.

Further investigation using source observations and provider metadata would be necessary to establish the cause of individual discrepancies.

## Deferred Enhancements

The initial dashboard scope is considered complete. The following enhancements are deferred:

- Time-of-day analysis to quantify provider disagreement across opening, morning, midday, afternoon, and closing periods.
- Consecutive-bar validation to ensure return calculations compare truly adjacent observations.
- Further investigation of provider discrepancies using underlying OHLCV observations and available provider metadata.
- Additional date-range and historical comparison capabilities.
- Expanded analytical views as additional providers and market-data sources are introduced.

These enhancements are not required to consider the initial dashboard implementation complete.

## Completion Criteria

- [x] Establish secure Streamlit connectivity to Databricks SQL.
- [x] Authenticate using a Databricks service principal.
- [x] Retrieve market data from the Databricks Gold layer.
- [x] Implement connection status and data availability reporting.
- [x] Create interactive market-data exploration.
- [x] Display Yahoo Finance and Alpaca candlestick and volume charts.
- [x] Implement individual-symbol provider comparison.
- [x] Compare provider price movements and returns.
- [x] Identify matched and unmatched observations.
- [x] Implement cross-symbol provider analysis.
- [x] Visualize disagreement distributions and timestamp patterns.
- [x] Validate the dashboard against Databricks Gold data.

**Phase 6 Status: Complete**

The initial market-data comparison dashboard is implemented and validated. It provides an interactive consumer application for exploring market data and identifying differences between Yahoo Finance and Alpaca observations.

The dashboard establishes a foundation for future provider-quality analysis without expanding the current phase into a broader data-quality or anomaly-detection project.
