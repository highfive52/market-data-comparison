# Databricks notebook source
# ruff: noqa: F821
# pyright: reportUndefinedVariable=false

# MAGIC %md
# MAGIC # Phase 5 – Gold Layer Validation
# MAGIC
# MAGIC **Purpose:** Validate the dbt-managed Gold market-bars table against the current
# MAGIC records in the unified Silver table.
# MAGIC
# MAGIC **Source:** `mdc_dev.silver.silver_market_bars`
# MAGIC
# MAGIC **Target:** `mdc_dev.gold.gold_market_bars`
# MAGIC
# MAGIC The checks use the current Silver SCD2 records (`__END_AT IS NULL`) as the
# MAGIC reference. Counts are calculated dynamically so the notebook remains useful
# MAGIC after subsequent provider ingestions and Gold rebuilds.

# COMMAND ----------

from pyspark.sql import functions as F

SILVER_TABLE = "mdc_dev.silver.silver_market_bars"
GOLD_TABLE = "mdc_dev.gold.gold_market_bars"

GOLD_COLUMNS = [
    "provider",
    "symbol",
    "bar_interval",
    "bar_timestamp_utc",
    "trading_date",
    "trading_session",
    "local_timestamp",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "trade_count",
    "vwap",
    "adj_close",
    "dividends",
    "stock_splits",
    "provider_feed",
    "adjustment",
]

REQUIRED_SILVER_COLUMNS = [
    *GOLD_COLUMNS,
    "__END_AT",
]

EXCLUDED_GOLD_COLUMNS = [
    "__START_AT",
    "__END_AT",
    "ingestion_run_id",
    "ingested_at_utc",
    "bronze_job_run_id",
    "bronze_ingested_at_utc",
    "silver_job_run_id",
    "silver_ingested_at_utc",
    "_rescued_data",
    "source_file_path",
    "source_file_name",
    "source_file_modification_time",
    "has_rescued_data",
    "quality_issue_codes",
    "is_valid",
]

validation_results = []


def record_check(name: str, passed: bool, details: str) -> None:
    """Record and display one validation result."""
    status = "PASS" if passed else "FAIL"
    validation_results.append(
        {
            "check": name,
            "details": details,
            "status": status,
        }
    )
    print(f"{status}: {name} — {details}")


# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Verify source and target tables

# COMMAND ----------

silver_exists = spark.catalog.tableExists(SILVER_TABLE)
gold_exists = spark.catalog.tableExists(GOLD_TABLE)

record_check(
    "Silver source table exists",
    silver_exists,
    SILVER_TABLE,
)
record_check(
    "Gold target table exists",
    gold_exists,
    GOLD_TABLE,
)

if not silver_exists or not gold_exists:
    raise AssertionError(
        "Phase 5 validation cannot continue because the Silver source or Gold target table is missing."
    )

silver_df = spark.table(SILVER_TABLE)
gold_df = spark.table(GOLD_TABLE)

silver_columns = set(silver_df.columns)
gold_columns = set(gold_df.columns)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Validate the Gold schema and data contract

# COMMAND ----------

missing_silver_columns = sorted(set(REQUIRED_SILVER_COLUMNS) - silver_columns)
missing_gold_columns = sorted(set(GOLD_COLUMNS) - gold_columns)
unexpected_gold_columns = sorted(set(gold_df.columns) - set(GOLD_COLUMNS))
excluded_columns_present = sorted(set(EXCLUDED_GOLD_COLUMNS) & gold_columns)

record_check(
    "Silver contains required source columns",
    not missing_silver_columns,
    f"Missing columns: {missing_silver_columns}",
)
record_check(
    "Gold contains all contract columns",
    not missing_gold_columns,
    f"Missing columns: {missing_gold_columns}",
)
record_check(
    "Gold contains only contract columns",
    not unexpected_gold_columns,
    f"Unexpected columns: {unexpected_gold_columns}",
)
record_check(
    "Gold excludes operational and SCD2 metadata",
    not excluded_columns_present,
    f"Excluded columns present: {excluded_columns_present}",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Validate current Silver and Gold row counts

# COMMAND ----------

silver_current_df = silver_df.filter(F.col("__END_AT").isNull()).select(*GOLD_COLUMNS)

silver_total_count = silver_current_df.count()
gold_total_count = gold_df.count()

record_check(
    "Current Silver and Gold total row counts match",
    silver_total_count == gold_total_count,
    f"Current Silver: {silver_total_count:,}; Gold: {gold_total_count:,}",
)

silver_provider_counts = silver_current_df.groupBy("provider").agg(
    F.count("*").alias("silver_current_rows")
)

gold_provider_counts = gold_df.groupBy("provider").agg(F.count("*").alias("gold_rows"))

provider_count_comparison = (
    silver_provider_counts.join(gold_provider_counts, "provider", "full_outer")
    .select(
        "provider",
        F.coalesce(F.col("silver_current_rows"), F.lit(0)).alias("silver_current_rows"),
        F.coalesce(F.col("gold_rows"), F.lit(0)).alias("gold_rows"),
    )
    .withColumn(
        "difference",
        F.col("gold_rows") - F.col("silver_current_rows"),
    )
    .orderBy("provider")
)

display(provider_count_comparison)

provider_count_mismatches = provider_count_comparison.filter(
    F.col("difference") != 0
).count()

record_check(
    "Current Silver and Gold row counts match by provider",
    provider_count_mismatches == 0,
    f"Provider count mismatches: {provider_count_mismatches}",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Validate Gold business keys

# COMMAND ----------

BUSINESS_KEY_COLUMNS = [
    "provider",
    "symbol",
    "bar_interval",
    "bar_timestamp_utc",
]

null_key_condition = F.lit(False)
for column_name in BUSINESS_KEY_COLUMNS:
    null_key_condition = null_key_condition | F.col(column_name).isNull()

null_key_rows = gold_df.filter(null_key_condition).count()

record_check(
    "Gold business-key columns are non-null",
    null_key_rows == 0,
    f"Rows with one or more null business-key values: {null_key_rows}",
)

duplicate_key_groups = (
    gold_df.groupBy(*BUSINESS_KEY_COLUMNS).count().filter(F.col("count") > 1)
)

duplicate_key_count = duplicate_key_groups.count()

record_check(
    "Gold business key is unique",
    duplicate_key_count == 0,
    f"Duplicate business-key groups: {duplicate_key_count}",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Validate provider and symbol coverage

# COMMAND ----------

silver_provider_symbol_pairs = silver_current_df.select("provider", "symbol").distinct()

gold_provider_symbol_pairs = gold_df.select("provider", "symbol").distinct()

silver_pairs_missing_from_gold = silver_provider_symbol_pairs.join(
    gold_provider_symbol_pairs,
    ["provider", "symbol"],
    "left_anti",
).count()

gold_pairs_missing_from_silver = gold_provider_symbol_pairs.join(
    silver_provider_symbol_pairs,
    ["provider", "symbol"],
    "left_anti",
).count()

record_check(
    "Gold preserves Silver provider and symbol coverage",
    silver_pairs_missing_from_gold == 0 and gold_pairs_missing_from_silver == 0,
    (
        f"Silver pairs missing from Gold: {silver_pairs_missing_from_gold}; "
        f"Gold pairs missing from Silver: {gold_pairs_missing_from_silver}"
    ),
)

display(
    gold_df.groupBy("provider")
    .agg(
        F.count("*").alias("row_count"),
        F.countDistinct("symbol").alias("symbol_count"),
        F.min("bar_timestamp_utc").alias("earliest_bar_utc"),
        F.max("bar_timestamp_utc").alias("latest_bar_utc"),
    )
    .orderBy("provider")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Validate exact current-record parity
# MAGIC
# MAGIC Compare every Gold contract column in both directions. This verifies that
# MAGIC Gold contains the current Silver observations without silently dropping,
# MAGIC adding, or changing contract values.

# COMMAND ----------

silver_contract_df = silver_current_df.select(*GOLD_COLUMNS)
gold_contract_df = gold_df.select(*GOLD_COLUMNS)

silver_rows_missing_from_gold = silver_contract_df.exceptAll(gold_contract_df).count()

gold_rows_missing_from_silver = gold_contract_df.exceptAll(silver_contract_df).count()

record_check(
    "Gold contains every current Silver contract record",
    silver_rows_missing_from_gold == 0,
    f"Current Silver records absent from Gold: {silver_rows_missing_from_gold}",
)

record_check(
    "Gold contains no additional or altered contract records",
    gold_rows_missing_from_silver == 0,
    f"Gold records absent from current Silver: {gold_rows_missing_from_silver}",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Validation summary
# MAGIC
# MAGIC The notebook fails if any validation check fails.

# COMMAND ----------

results_df = spark.createDataFrame(validation_results)

display(results_df)

total_checks = len(validation_results)
passed_checks = sum(1 for result in validation_results if result["status"] == "PASS")
failed_checks = total_checks - passed_checks

print(f"Total checks: {total_checks}")
print(f"Passed: {passed_checks}")
print(f"Failed: {failed_checks}")

if failed_checks:
    failed_names = [
        result["check"] for result in validation_results if result["status"] == "FAIL"
    ]
    raise AssertionError(f"Phase 5 Gold validation failed: {failed_names}")

print("Phase 5 Gold validation completed successfully.")
