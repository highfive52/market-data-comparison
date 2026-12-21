# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 3 — Bronze Ingestion Validation
# MAGIC
# MAGIC **Objective:** Validate that Alpaca and Yahoo historical market data
# MAGIC have been incrementally ingested from raw Parquet files into their
# MAGIC provider-specific Bronze Delta tables.
# MAGIC
# MAGIC **Validation scope:**
# MAGIC - Bronze table existence and provider-specific schemas
# MAGIC - Source extraction metadata
# MAGIC - Bronze pipeline execution metadata
# MAGIC - Source-file lineage
# MAGIC - Raw landing versus Bronze row-count reconciliation
# MAGIC - Row counts by extraction run
# MAGIC
# MAGIC Bronze preserves provider observations. Business deduplication,
# MAGIC normalization, and data-quality remediation belong to Silver.

# COMMAND ----------

# ruff: noqa: F821
# pyright: reportUndefinedVariable=false

from pyspark.sql import functions as F

CATALOG = "mdc_dev"
SCHEMA = "bronze"

RAW_VOLUME = "/Volumes/mdc_dev/bronze/raw_market_data"

PROVIDERS = {
    "alpaca": {
        "source_path": f"{RAW_VOLUME}/provider=alpaca/",
        "table": f"{CATALOG}.{SCHEMA}.alpaca_historical_bars",
        "required_columns": {
            "symbol",
            "timestamp",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "trade_count",
            "vwap",
            "provider",
            "feed",
            "adjustment",
            "interval",
            "trading_date",
        },
    },
    "yahoo": {
        "source_path": f"{RAW_VOLUME}/provider=yahoo/",
        "table": f"{CATALOG}.{SCHEMA}.yahoo_historical_bars",
        "required_columns": {
            "symbol",
            "Datetime",
            "Open",
            "High",
            "Low",
            "Close",
            "adj_close",
            "Volume",
            "Dividends",
            "stock_splits",
            "provider",
            "interval",
            "trading_date",
        },
    },
}

EXTRACTION_METADATA = {
    "ingestion_run_id",
    "ingested_at_utc",
}

BRONZE_METADATA = {
    "bronze_job_run_id",
    "bronze_ingested_at_utc",
}

FILE_LINEAGE = {
    "source_file_path",
    "source_file_name",
    "source_file_modification_time",
}

validation_results = []


def record_result(check_name, passed, details):
    validation_results.append(
        {
            "check": check_name,
            "status": "PASS" if passed else "FAIL",
            "details": str(details),
        }
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Verify Bronze tables exist

# COMMAND ----------

for provider, config in PROVIDERS.items():
    table_name = config["table"]
    exists = spark.catalog.tableExists(table_name)

    record_result(
        f"{provider}: Bronze table exists",
        exists,
        table_name,
    )

display(spark.createDataFrame(validation_results))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Validate provider-specific schemas

# COMMAND ----------

bronze_dataframes = {}
raw_dataframes = {}

for provider, config in PROVIDERS.items():
    table_name = config["table"]

    if not spark.catalog.tableExists(table_name):
        continue

    bronze_df = spark.table(table_name)
    raw_df = spark.read.parquet(config["source_path"])

    bronze_dataframes[provider] = bronze_df
    raw_dataframes[provider] = raw_df

    actual_columns = set(bronze_df.columns)

    required_columns = (
        config["required_columns"]
        | EXTRACTION_METADATA
        | BRONZE_METADATA
        | FILE_LINEAGE
    )

    missing_columns = sorted(required_columns - actual_columns)

    record_result(
        f"{provider}: required columns present",
        not missing_columns,
        f"Missing columns: {missing_columns}",
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Validate extraction, Bronze, and file metadata

# COMMAND ----------

metadata_columns = EXTRACTION_METADATA | BRONZE_METADATA | FILE_LINEAGE

for provider, bronze_df in bronze_dataframes.items():
    null_counts = (
        bronze_df.agg(
            *[
                F.sum(F.when(F.col(column).isNull(), 1).otherwise(0)).alias(column)
                for column in sorted(metadata_columns)
            ]
        )
        .first()
        .asDict()
    )

    failed_columns = {
        column: count
        for column, count in null_counts.items()
        if count is None or count > 0
    }

    record_result(
        f"{provider}: metadata populated",
        not failed_columns,
        f"Null metadata counts: {failed_columns}",
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Reconcile raw landing and Bronze row counts

# COMMAND ----------

reconciliation_results = []

for provider in PROVIDERS:
    if provider not in bronze_dataframes:
        continue

    raw_df = raw_dataframes[provider]
    bronze_df = bronze_dataframes[provider]

    raw_count = raw_df.count()
    bronze_count = bronze_df.count()

    matches = raw_count == bronze_count

    reconciliation_results.append(
        {
            "provider": provider,
            "raw_rows": raw_count,
            "bronze_rows": bronze_count,
            "difference": bronze_count - raw_count,
            "matches": matches,
        }
    )

    record_result(
        f"{provider}: raw versus Bronze row count",
        matches and raw_count > 0,
        f"Raw={raw_count}, Bronze={bronze_count}",
    )

reconciliation_df = spark.createDataFrame(reconciliation_results)

display(reconciliation_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Reconcile row counts by extraction run
# MAGIC
# MAGIC Each extraction run should be represented in Bronze with the same
# MAGIC number of observations as its raw Parquet landing data.

# COMMAND ----------

run_reconciliation_results = {}

for provider in PROVIDERS:
    if provider not in bronze_dataframes:
        continue

    raw_df = raw_dataframes[provider]
    bronze_df = bronze_dataframes[provider]

    raw_runs = (
        raw_df.groupBy("ingestion_run_id")
        .count()
        .withColumnRenamed("count", "raw_rows")
    )

    bronze_runs = (
        bronze_df.groupBy("ingestion_run_id")
        .count()
        .withColumnRenamed("count", "bronze_rows")
    )

    comparison = (
        raw_runs.join(
            bronze_runs,
            on="ingestion_run_id",
            how="full_outer",
        )
        .fillna(0, subset=["raw_rows", "bronze_rows"])
        .withColumn(
            "matches",
            F.col("raw_rows") == F.col("bronze_rows"),
        )
        .withColumn("provider", F.lit(provider))
    )

    run_reconciliation_results[provider] = comparison

    display(
        comparison.select(
            "provider",
            "ingestion_run_id",
            "raw_rows",
            "bronze_rows",
            "matches",
        ).orderBy("ingestion_run_id")
    )

    failed_runs = comparison.filter(~F.col("matches")).count()

    record_result(
        f"{provider}: extraction-run reconciliation",
        failed_runs == 0,
        f"Runs with mismatched row counts: {failed_runs}",
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Inspect Bronze execution metadata

# COMMAND ----------

for provider, bronze_df in bronze_dataframes.items():
    print(f"Bronze execution metadata: {provider}")

    display(
        bronze_df.groupBy(
            "bronze_job_run_id",
            "bronze_ingested_at_utc",
        )
        .agg(
            F.count("*").alias("row_count"),
            F.countDistinct("ingestion_run_id").alias("extraction_runs"),
        )
        .orderBy(F.col("bronze_ingested_at_utc").desc())
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Inspect provider-specific Bronze observations

# COMMAND ----------

for provider, bronze_df in bronze_dataframes.items():
    print(f"Sample Bronze observations: {provider}")

    display(bronze_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Validation summary
# MAGIC
# MAGIC All required checks must pass before Phase 3 is considered complete.

# COMMAND ----------

results_df = spark.createDataFrame(validation_results)

display(results_df)

failed_checks = [result for result in validation_results if result["status"] == "FAIL"]

print(f"Total checks: {len(validation_results)}")
print(f"Passed: {len(validation_results) - len(failed_checks)}")
print(f"Failed: {len(failed_checks)}")

if failed_checks:
    raise AssertionError(f"Phase 3 validation failed: {len(failed_checks)} check(s).")

print("Phase 3 Bronze validation completed successfully.")
