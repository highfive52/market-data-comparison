# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 2 — Alpaca Historical Ingestion Validation
# MAGIC
# MAGIC **Objective:** Validate that Alpaca historical market data was successfully
# MAGIC extracted and landed as Parquet in the Unity Catalog Volume.
# MAGIC
# MAGIC This notebook validates the landing layer only. Bronze Delta ingestion
# MAGIC and Bronze metadata validation belong to a later phase.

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
    "ingestion_run_id",
    "dded0d69-5a58-4fce-a129-0080a70f7008",
    "Ingestion run ID",
)

dbutils.widgets.text("trading_date", "2026-12-18", "Trading date")
dbutils.widgets.text("expected_rows", "3176", "Expected row count (0 disables check)")
dbutils.widgets.text(
    "expected_symbols",
    '["AAPL","MSFT","NVDA","AMD","META","AMZN","GOOGL","TSLA"]',
    "Expected symbols (JSON array)",
)

# COMMAND ----------

catalog = "mdc_dev"
schema = "bronze"
volume = "raw_market_data"

ingestion_run_id = dbutils.widgets.get("ingestion_run_id")
trading_date = dbutils.widgets.get("trading_date")
expected_rows = int(dbutils.widgets.get("expected_rows"))
expected_symbols = set(json.loads(dbutils.widgets.get("expected_symbols")))

volume_path = (
    f"/Volumes/{catalog}/{schema}/{volume}/"
    f"provider=alpaca/"
    f"ingestion_run_id={ingestion_run_id}/"
)

parquet_path = f"{volume_path}data.parquet"

print(f"Validating: {parquet_path}")
print(f"Trading date: {trading_date}")
print(f"Expected symbols: {sorted(expected_symbols)}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Read landed Parquet file

# COMMAND ----------

df = spark.read.parquet(parquet_path)

display(df.limit(20))

df.printSchema()

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Define validation helpers

# COMMAND ----------

validation_results = []


def validate(name: str, condition: bool, detail: str) -> None:
    """Record a validation result and fail immediately when it does not pass."""
    status = "PASS" if condition else "FAIL"

    validation_results.append(
        {
            "validation": name,
            "status": status,
            "detail": detail,
        }
    )

    print(f"{status}: {name} — {detail}")

    if not condition:
        raise AssertionError(f"Validation failed: {name}. {detail}")


# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Validate file schema

# COMMAND ----------

required_columns = {
    "symbol",
    "timestamp",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "provider",
    "feed",
    "adjustment",
    "interval",
    "trading_date",
    "ingestion_run_id",
    "ingested_at_utc",
}

missing_columns = required_columns - set(df.columns)

validate(
    "Required columns",
    not missing_columns,
    f"Missing columns: {sorted(missing_columns)}",
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Validate row count and symbols

# COMMAND ----------

row_count = df.count()

validate(
    "Non-empty dataset",
    row_count > 0,
    f"Rows landed: {row_count}",
)

if expected_rows > 0:
    validate(
        "Expected row count",
        row_count == expected_rows,
        f"Expected {expected_rows}; found {row_count}",
    )

actual_symbols = {row["symbol"] for row in df.select("symbol").distinct().collect()}

validate(
    "Expected symbols",
    actual_symbols == expected_symbols,
    (f"Expected: {sorted(expected_symbols)}; found: {sorted(actual_symbols)}"),
)

display(df.groupBy("symbol").count().orderBy("symbol"))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 6. Validate extraction metadata

# COMMAND ----------

metadata_checks = {
    "provider": "alpaca",
    "feed": "iex",
    "adjustment": "raw",
    "interval": "1m",
    "trading_date": trading_date,
    "ingestion_run_id": ingestion_run_id,
}

for column_name, expected_value in metadata_checks.items():
    actual_values = [row[0] for row in df.select(column_name).distinct().collect()]

    validate(
        f"Metadata: {column_name}",
        actual_values == [expected_value],
        f"Expected {expected_value!r}; found {actual_values!r}",
    )

validate(
    "Extraction timestamp populated",
    df.filter(F.col("ingested_at_utc").isNull()).count() == 0,
    "All records have an extraction timestamp.",
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 7. Validate timestamps and required values

# COMMAND ----------

required_non_null = [
    "symbol",
    "timestamp",
    "open",
    "high",
    "low",
    "close",
    "volume",
]

null_counts = {
    column_name: df.filter(F.col(column_name).isNull()).count()
    for column_name in required_non_null
}

validate(
    "Required fields are populated",
    all(count == 0 for count in null_counts.values()),
    f"Null counts: {null_counts}",
)

timestamps_outside_date = df.filter(
    F.to_date("timestamp") != F.lit(trading_date).cast("date")
).count()

validate(
    "Timestamps match trading date",
    timestamps_outside_date == 0,
    f"Records outside {trading_date}: {timestamps_outside_date}",
)

timestamp_summary = df.agg(
    F.min("timestamp").alias("first_timestamp_utc"),
    F.max("timestamp").alias("last_timestamp_utc"),
)

display(timestamp_summary)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 8. Validate OHLCV values

# COMMAND ----------

invalid_ohlc = df.filter(
    (F.col("high") < F.col("low"))
    | (F.col("high") < F.col("open"))
    | (F.col("high") < F.col("close"))
    | (F.col("low") > F.col("open"))
    | (F.col("low") > F.col("close"))
).count()

validate(
    "OHLC relationships",
    invalid_ohlc == 0,
    f"Invalid OHLC records: {invalid_ohlc}",
)

negative_volume = df.filter(F.col("volume") < 0).count()

validate(
    "Non-negative volume",
    negative_volume == 0,
    f"Records with negative volume: {negative_volume}",
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 9. Check duplicate provider bars

# COMMAND ----------

duplicate_bars = (
    df.groupBy("symbol", "timestamp").count().filter(F.col("count") > 1).count()
)

validate(
    "Unique symbol/timestamp combinations",
    duplicate_bars == 0,
    f"Duplicate bar keys: {duplicate_bars}",
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 10. Validation summary

# COMMAND ----------

summary_df = spark.createDataFrame(validation_results)

display(summary_df)

print("Phase 2 Alpaca landing validation completed successfully.")
print(f"Trading date: {trading_date}")
print(f"Rows landed: {row_count}")
print(f"Symbols: {sorted(actual_symbols)}")
print(f"Ingestion run ID: {ingestion_run_id}")
print(f"Parquet file: {parquet_path}")
