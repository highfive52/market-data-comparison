# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 2 — Provider Historical Ingestion Validation
# MAGIC
# MAGIC **Objective:** Validate that Alpaca and Yahoo historical market data
# MAGIC were successfully extracted and landed as Parquet in the Unity Catalog Volume.
# MAGIC
# MAGIC This notebook validates the raw landing layer only.
# MAGIC
# MAGIC - Provider-native source columns and values are preserved.
# MAGIC - Extraction metadata is present and populated.
# MAGIC - No deduplication, normalization, or cross-provider transformations are performed.
# MAGIC - Bronze Delta ingestion and Bronze metadata validation belong to a later phase.

# ruff: noqa: F821
# pyright: reportMissingImports=false

# COMMAND ----------

import json

from pyspark.sql import functions as F

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Configure validation

# COMMAND ----------

dbutils.widgets.text(
    "alpaca_ingestion_run_id",
    "dded0d69-5a58-4fce-a129-0080a70f7008",
    "Alpaca ingestion run ID",
)

dbutils.widgets.text(
    "yahoo_ingestion_run_id",
    "5e6cc585-3f65-482d-b9f1-c3e85ff72318",
    "Yahoo ingestion run ID",
)

dbutils.widgets.text("trading_date", "2026-12-18", "Trading date")

dbutils.widgets.text("alpaca_expected_rows", "3176", "Alpaca expected rows")
dbutils.widgets.text("yahoo_expected_rows", "3120", "Yahoo expected rows")

dbutils.widgets.text(
    "expected_symbols",
    '["AAPL","MSFT","NVDA","AMD","META","AMZN","GOOGL","TSLA"]',
    "Expected symbols (JSON array)",
)

# COMMAND ----------

catalog = "mdc_dev"
schema = "bronze"
volume = "raw_market_data"

alpaca_ingestion_run_id = dbutils.widgets.get("alpaca_ingestion_run_id")
yahoo_ingestion_run_id = dbutils.widgets.get("yahoo_ingestion_run_id")

trading_date = dbutils.widgets.get("trading_date")

alpaca_expected_rows = int(dbutils.widgets.get("alpaca_expected_rows"))
yahoo_expected_rows = int(dbutils.widgets.get("yahoo_expected_rows"))

expected_symbols = set(json.loads(dbutils.widgets.get("expected_symbols")))

volume_path = f"/Volumes/{catalog}/{schema}/{volume}"

print(f"Trading date: {trading_date}")
print(f"Expected symbols: {sorted(expected_symbols)}")
print(f"Volume: {volume_path}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Define validation helpers

# COMMAND ----------

validation_results = []


def validate(
    provider: str,
    name: str,
    condition: bool,
    detail: str,
) -> None:
    """Record a validation result and fail immediately when it does not pass."""

    status = "PASS" if condition else "FAIL"

    validation_results.append(
        {
            "provider": provider,
            "validation": name,
            "status": status,
            "detail": detail,
        }
    )

    print(f"{status}: {provider} — {name} — {detail}")

    if not condition:
        raise AssertionError(f"{provider} validation failed: {name}. {detail}")


def validate_provider(
    provider: str,
    ingestion_run_id: str,
    expected_rows: int,
):
    """Read and validate one provider's raw landing dataset."""

    provider_path = (
        f"{volume_path}/provider={provider}/ingestion_run_id={ingestion_run_id}/"
    )

    if provider == "alpaca":
        parquet_path = f"{provider_path}data.parquet"
    else:
        parquet_path = f"{provider_path}trading_date={trading_date}/data.parquet"

    print(f"\nValidating {provider}: {parquet_path}")

    df = spark.read.parquet(parquet_path)

    display(df.limit(10))
    df.printSchema()

    # --------------------------------------------------------
    # Required source and extraction metadata columns
    # --------------------------------------------------------

    common_columns = {
        "symbol",
        "provider",
        "interval",
        "ingestion_run_id",
        "ingested_at_utc",
    }

    if provider == "alpaca":
        required_columns = common_columns | {
            "timestamp",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "feed",
            "adjustment",
            "trading_date",
        }
    else:
        required_columns = common_columns | {
            "Datetime",
            "Open",
            "High",
            "Low",
            "Close",
            "Adj Close",
            "Volume",
            "Dividends",
            "Stock Splits",
        }

    missing_columns = required_columns - set(df.columns)

    validate(
        provider,
        "Required source and metadata columns",
        not missing_columns,
        f"Missing columns: {sorted(missing_columns)}",
    )

    # --------------------------------------------------------
    # Row count and symbol coverage
    # --------------------------------------------------------

    row_count = df.count()

    validate(
        provider,
        "Non-empty dataset",
        row_count > 0,
        f"Rows landed: {row_count}",
    )

    if expected_rows > 0:
        validate(
            provider,
            "Expected row count",
            row_count == expected_rows,
            f"Expected {expected_rows}; found {row_count}",
        )

    actual_symbols = {row["symbol"] for row in df.select("symbol").distinct().collect()}

    validate(
        provider,
        "Expected symbols",
        actual_symbols == expected_symbols,
        (f"Expected: {sorted(expected_symbols)}; found: {sorted(actual_symbols)}"),
    )

    symbol_counts = df.groupBy("symbol").count().orderBy("symbol")

    display(symbol_counts)

    # --------------------------------------------------------
    # Extraction metadata
    # --------------------------------------------------------

    metadata_checks = {
        "provider": provider,
        "interval": "1m",
        "ingestion_run_id": ingestion_run_id,
    }

    if provider == "alpaca":
        metadata_checks.update(
            {
                "feed": "iex",
                "adjustment": "raw",
                "trading_date": trading_date,
            }
        )

    for column_name, expected_value in metadata_checks.items():
        actual_values = [row[0] for row in df.select(column_name).distinct().collect()]

        validate(
            provider,
            f"Metadata: {column_name}",
            actual_values == [expected_value],
            f"Expected {expected_value!r}; found {actual_values!r}",
        )

    validate(
        provider,
        "Extraction timestamp populated",
        df.filter(F.col("ingested_at_utc").isNull()).count() == 0,
        "All records have an extraction timestamp.",
    )

    # --------------------------------------------------------
    # Timestamp validation
    # --------------------------------------------------------

    timestamp_column = "timestamp" if provider == "alpaca" else "Datetime"

    validate(
        provider,
        "Timestamp populated",
        df.filter(F.col(timestamp_column).isNull()).count() == 0,
        f"All records have {timestamp_column} populated.",
    )

    if provider == "alpaca":
        timestamps_outside_date = df.filter(
            F.to_date(timestamp_column) != F.lit(trading_date).cast("date")
        ).count()
    else:
        # Yahoo timestamps represent timezone-aware instants.
        # Convert to New York time to determine the trading date.
        timestamps_outside_date = df.filter(
            F.to_date(
                F.from_utc_timestamp(
                    F.col(timestamp_column),
                    "America/New_York",
                )
            )
            != F.lit(trading_date).cast("date")
        ).count()

    validate(
        provider,
        "Timestamps match trading date",
        timestamps_outside_date == 0,
        f"Records outside {trading_date}: {timestamps_outside_date}",
    )

    timestamp_summary = df.agg(
        F.min(timestamp_column).alias("first_timestamp"),
        F.max(timestamp_column).alias("last_timestamp"),
    )

    display(timestamp_summary)

    return {
        "provider": provider,
        "ingestion_run_id": ingestion_run_id,
        "parquet_path": parquet_path,
        "row_count": row_count,
        "symbols": actual_symbols,
        "symbol_counts": symbol_counts,
        "dataframe": df,
    }


# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Validate Alpaca landing

# COMMAND ----------

alpaca_result = validate_provider(
    provider="alpaca",
    ingestion_run_id=alpaca_ingestion_run_id,
    expected_rows=alpaca_expected_rows,
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Validate Yahoo landing

# COMMAND ----------

yahoo_result = validate_provider(
    provider="yahoo",
    ingestion_run_id=yahoo_ingestion_run_id,
    expected_rows=yahoo_expected_rows,
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Compare provider landing results
# MAGIC
# MAGIC This section compares landing counts and symbol coverage only.
# MAGIC Different provider row counts are not automatically a data quality failure.
# MAGIC No records are filtered, deduplicated, or modified.

# COMMAND ----------

comparison_rows = [
    {
        "provider": alpaca_result["provider"],
        "ingestion_run_id": alpaca_result["ingestion_run_id"],
        "rows_landed": alpaca_result["row_count"],
        "symbol_count": len(alpaca_result["symbols"]),
    },
    {
        "provider": yahoo_result["provider"],
        "ingestion_run_id": yahoo_result["ingestion_run_id"],
        "rows_landed": yahoo_result["row_count"],
        "symbol_count": len(yahoo_result["symbols"]),
    },
]

comparison_df = spark.createDataFrame(comparison_rows)

display(comparison_df)

row_difference = alpaca_result["row_count"] - yahoo_result["row_count"]

print(f"Alpaca rows: {alpaca_result['row_count']}")
print(f"Yahoo rows: {yahoo_result['row_count']}")
print(f"Row count difference (Alpaca - Yahoo): {row_difference}")

validate(
    "comparison",
    "Matching symbol coverage",
    alpaca_result["symbols"] == yahoo_result["symbols"],
    f"Symbols: {sorted(alpaca_result['symbols'])}",
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 6. Inspect provider-native schemas
# MAGIC
# MAGIC The landing layer preserves provider-specific source representations.
# MAGIC Schema differences are expected and are not treated as validation failures.

# COMMAND ----------

print("Alpaca source columns:")
print(alpaca_result["dataframe"].columns)

print("\nYahoo source columns:")
print(yahoo_result["dataframe"].columns)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 7. Validation summary

# COMMAND ----------

summary_df = spark.createDataFrame(validation_results)

display(summary_df)

print("Phase 2 provider landing validation completed successfully.")
print(f"Trading date: {trading_date}")
print(f"Alpaca rows landed: {alpaca_result['row_count']}")
print(f"Yahoo rows landed: {yahoo_result['row_count']}")
print(f"Alpaca ingestion run ID: {alpaca_ingestion_run_id}")
print(f"Yahoo ingestion run ID: {yahoo_ingestion_run_id}")
