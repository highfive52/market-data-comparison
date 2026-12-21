# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 4 — Silver Normalization and Data Quality Validation
# MAGIC
# MAGIC **Objective:** Validate the unified Silver market bars table, including
# MAGIC provider normalization, lineage, timestamp conversion, data quality,
# MAGIC and AUTO CDC SCD Type 2 behavior.
# MAGIC
# MAGIC **Target:** `mdc_dev.silver.silver_market_bars`
# MAGIC
# MAGIC This notebook validates the Silver layer. Bronze ingestion validation
# MAGIC belongs to Phase 3. Controlled repeat-extraction and correction tests
# MAGIC are separate behavioral tests.

# COMMAND ----------

# ruff: noqa: F821
# pyright: reportMissingImports=false

from functools import reduce

from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuration

# COMMAND ----------

dbutils.widgets.text("catalog", "mdc_dev")
dbutils.widgets.text("schema", "silver")
dbutils.widgets.text("expected_alpaca_current", "3176")
dbutils.widgets.text("expected_yahoo_current", "3120")
dbutils.widgets.text("expected_symbols", "8")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")

EXPECTED_ALPACA_CURRENT = int(dbutils.widgets.get("expected_alpaca_current"))
EXPECTED_YAHOO_CURRENT = int(dbutils.widgets.get("expected_yahoo_current"))
EXPECTED_SYMBOLS = int(dbutils.widgets.get("expected_symbols"))

TABLE_NAME = f"{CATALOG}.{SCHEMA}.silver_market_bars"
INTERMEDIATE_TABLE_NAME = f"{CATALOG}.{SCHEMA}.silver_market_bars_source"

BUSINESS_KEY = [
    "provider",
    "symbol",
    "bar_interval",
    "bar_timestamp_utc",
]

LINEAGE_COLUMNS = [
    "ingestion_run_id",
    "ingested_at_utc",
    "bronze_job_run_id",
    "bronze_ingested_at_utc",
    "silver_job_run_id",
    "silver_ingested_at_utc",
]

TRACKED_MARKET_COLUMNS = [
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

print(f"Validating: {TABLE_NAME}")
print(f"Expected Alpaca current observations: {EXPECTED_ALPACA_CURRENT}")
print(f"Expected Yahoo current observations: {EXPECTED_YAHOO_CURRENT}")
print(f"Expected symbols per provider: {EXPECTED_SYMBOLS}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Load Silver target

# COMMAND ----------

assert spark.catalog.tableExists(TABLE_NAME), (
    f"Silver target does not exist: {TABLE_NAME}"
)

silver = spark.read.table(TABLE_NAME)

current = silver.filter(F.col("__END_AT").isNull())

print(f"Total SCD2 versions: {silver.count():,}")
print(f"Current versions: {current.count():,}")
print(f"Historical versions: {silver.filter(F.col('__END_AT').isNotNull()).count():,}")

display(silver.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Validation framework

# COMMAND ----------

validation_results = []


def validate(name, condition, details=""):
    """Record a validation result without stopping subsequent checks."""

    passed = bool(condition)

    validation_results.append(
        {
            "check": name,
            "status": "PASS" if passed else "FAIL",
            "details": str(details),
        }
    )

    print(
        f"{'PASS' if passed else 'FAIL'}: {name}" + (f" — {details}" if details else "")
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Schema validation

# COMMAND ----------

required_columns = [
    "provider",
    "symbol",
    "bar_interval",
    "bar_timestamp_utc",
    "local_timestamp",
    "trading_date",
    "trading_session",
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
    "source_trading_date",
    *LINEAGE_COLUMNS,
    "_rescued_data",
    "source_file_path",
    "source_file_name",
    "source_file_modification_time",
    "has_rescued_data",
    "quality_issue_codes",
    "is_valid",
    "__START_AT",
    "__END_AT",
]

actual_columns = silver.columns
missing_columns = sorted(set(required_columns) - set(actual_columns))

validate(
    "Required Silver columns exist",
    not missing_columns,
    f"Missing columns: {missing_columns}",
)

# Provider-specific attributes must remain available in the unified schema.
validate(
    "Provider-specific market attributes exist",
    set(TRACKED_MARKET_COLUMNS).issubset(set(actual_columns)),
)

validate(
    "SCD2 start and end columns exist",
    {"__START_AT", "__END_AT"}.issubset(set(actual_columns)),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Provider and observation counts

# COMMAND ----------

provider_counts = (
    current.groupBy("provider")
    .agg(
        F.count("*").alias("current_versions"),
        F.countDistinct("symbol").alias("symbols"),
    )
    .orderBy("provider")
)

display(provider_counts)

provider_results = {
    row["provider"]: {
        "current_versions": row["current_versions"],
        "symbols": row["symbols"],
    }
    for row in provider_counts.collect()
}

alpaca_count = provider_results.get("alpaca", {}).get("current_versions", 0)
yahoo_count = provider_results.get("yahoo", {}).get("current_versions", 0)

alpaca_symbols = provider_results.get("alpaca", {}).get("symbols", 0)
yahoo_symbols = provider_results.get("yahoo", {}).get("symbols", 0)

validate(
    "Alpaca current observation count",
    alpaca_count == EXPECTED_ALPACA_CURRENT,
    f"Expected {EXPECTED_ALPACA_CURRENT:,}; found {alpaca_count:,}",
)

validate(
    "Yahoo current observation count",
    yahoo_count == EXPECTED_YAHOO_CURRENT,
    f"Expected {EXPECTED_YAHOO_CURRENT:,}; found {yahoo_count:,}",
)

validate(
    "Alpaca symbol count",
    alpaca_symbols == EXPECTED_SYMBOLS,
    f"Expected {EXPECTED_SYMBOLS}; found {alpaca_symbols}",
)

validate(
    "Yahoo symbol count",
    yahoo_symbols == EXPECTED_SYMBOLS,
    f"Expected {EXPECTED_SYMBOLS}; found {yahoo_symbols}",
)

validate(
    "Only expected providers are present",
    set(provider_results).issubset({"alpaca", "yahoo"})
    and {"alpaca", "yahoo"}.issubset(set(provider_results)),
    f"Providers found: {sorted(provider_results)}",
)

validate(
    "Unified current observation count",
    current.count() == EXPECTED_ALPACA_CURRENT + EXPECTED_YAHOO_CURRENT,
    f"Current versions: {current.count():,}",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Business key and SCD2 validation

# COMMAND ----------

# Every current observation must have a complete business key.
null_key_conditions = [F.col(column).isNull() for column in BUSINESS_KEY]

null_key_condition = reduce(
    lambda left, right: left | right,
    null_key_conditions,
)

null_key_count = current.filter(null_key_condition).count()

validate(
    "Current business keys are complete",
    null_key_count == 0,
    f"Rows with null business-key fields: {null_key_count:,}",
)

# Exactly one current version must exist for each business key.
duplicate_current_keys = (
    current.groupBy(*BUSINESS_KEY).count().filter(F.col("count") > 1)
)

duplicate_current_count = duplicate_current_keys.count()

validate(
    "One current version per business key",
    duplicate_current_count == 0,
    f"Duplicate current keys: {duplicate_current_count:,}",
)

null_start_count = silver.filter(F.col("__START_AT").isNull()).count()

validate(
    "SCD2 start sequence is populated",
    null_start_count == 0,
    f"Rows with null __START_AT: {null_start_count:,}",
)

# Historical versions are reported, not required to be zero.
# They are expected to appear after controlled correction tests.
historical_count = silver.filter(F.col("__END_AT").isNotNull()).count()

total_versions = silver.count()
current_count = current.count()

print(f"Total versions: {total_versions:,}")
print(f"Current versions: {current_count:,}")
print(f"Historical versions: {historical_count:,}")

validate(
    "SCD2 version accounting",
    total_versions == current_count + historical_count,
    (
        f"{total_versions:,} total = "
        f"{current_count:,} current + {historical_count:,} historical"
    ),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Extraction, Bronze, and Silver lineage

# COMMAND ----------

lineage_null_counts = (
    silver.select(
        *[
            F.count(F.when(F.col(column).isNull(), 1)).alias(column)
            for column in LINEAGE_COLUMNS
        ]
    )
    .first()
    .asDict()
)

for column, null_count in lineage_null_counts.items():
    validate(
        f"Lineage populated: {column}",
        null_count == 0,
        f"Null rows: {null_count:,}",
    )

# Check source file lineage separately.
source_lineage_columns = [
    "source_file_path",
    "source_file_name",
    "source_file_modification_time",
]

source_lineage_null_counts = (
    silver.select(
        *[
            F.count(F.when(F.col(column).isNull(), 1)).alias(column)
            for column in source_lineage_columns
        ]
    )
    .first()
    .asDict()
)

for column, null_count in source_lineage_null_counts.items():
    validate(
        f"Source file lineage populated: {column}",
        null_count == 0,
        f"Null rows: {null_count:,}",
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Timestamp normalization and trading sessions

# COMMAND ----------

# Validate known observations from December 18, 2026.
# UTC timestamps are preserved; local timestamps use America/New_York.

timestamp_samples = (
    silver.filter(
        (F.col("symbol") == "AAPL")
        & (
            F.col("bar_timestamp_utc").isin(
                F.to_timestamp(F.lit("2026-12-18 13:23:00")),
                F.to_timestamp(F.lit("2026-12-18 14:30:00")),
            )
        )
    )
    .select(
        "provider",
        "bar_timestamp_utc",
        "local_timestamp",
        "trading_date",
        "trading_session",
    )
    .collect()
)

sample_results = {
    (
        row["provider"],
        row["bar_timestamp_utc"].strftime("%Y-%m-%d %H:%M:%S"),
    ): (
        row["local_timestamp"].strftime("%Y-%m-%d %H:%M:%S"),
        row["trading_date"].strftime("%Y-%m-%d"),
        row["trading_session"],
    )
    for row in timestamp_samples
}

expected_timestamp_samples = {
    ("alpaca", "2026-12-18 13:23:00"): (
        "2026-12-18 08:23:00",
        "2026-12-18",
        "pre_market",
    ),
    ("alpaca", "2026-12-18 14:30:00"): (
        "2026-12-18 09:30:00",
        "2026-12-18",
        "regular",
    ),
    ("yahoo", "2026-12-18 14:30:00"): (
        "2026-12-18 09:30:00",
        "2026-12-18",
        "regular",
    ),
}

validate(
    "Known UTC-to-New-York timestamp conversions",
    sample_results == expected_timestamp_samples,
    f"Expected 3 samples; found {len(sample_results)}",
)

# Validate that all records have derived local date and session fields.
missing_derived_fields = current.filter(
    F.col("local_timestamp").isNull()
    | F.col("trading_date").isNull()
    | F.col("trading_session").isNull()
).count()

validate(
    "Derived timestamp and session fields populated",
    missing_derived_fields == 0,
    f"Rows missing derived fields: {missing_derived_fields:,}",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Data quality validation

# COMMAND ----------

quality_null_counts = silver.select(
    F.count(F.when(F.col("is_valid").isNull(), 1)).alias("null_is_valid"),
    F.count(F.when(F.col("quality_issue_codes").isNull(), 1)).alias("null_issue_codes"),
    F.count(F.when(F.col("has_rescued_data").isNull(), 1)).alias("null_rescued_flag"),
).first()

validate(
    "Quality fields are populated",
    (
        quality_null_counts["null_is_valid"] == 0
        and quality_null_counts["null_issue_codes"] == 0
        and quality_null_counts["null_rescued_flag"] == 0
    ),
    (
        f"is_valid nulls: {quality_null_counts['null_is_valid']:,}; "
        f"issue-code nulls: {quality_null_counts['null_issue_codes']:,}; "
        f"rescued-flag nulls: {quality_null_counts['null_rescued_flag']:,}"
    ),
)

quality_mismatches = silver.filter(
    F.col("is_valid") != (F.size("quality_issue_codes") == 0)
).count()

validate(
    "Validity flag agrees with quality issue codes",
    quality_mismatches == 0,
    f"Mismatched rows: {quality_mismatches:,}",
)

rescued_flag_mismatches = silver.filter(
    F.col("has_rescued_data") != F.col("_rescued_data").isNotNull()
).count()

validate(
    "Rescued-data flag agrees with rescued payload",
    rescued_flag_mismatches == 0,
    f"Mismatched rows: {rescued_flag_mismatches:,}",
)

quality_summary = (
    silver.groupBy("provider")
    .agg(
        F.count("*").alias("total_versions"),
        F.count_if(F.col("is_valid")).alias("valid_versions"),
        F.count_if(~F.col("is_valid")).alias("invalid_versions"),
        F.count_if(F.col("has_rescued_data")).alias("rescued_versions"),
    )
    .orderBy("provider")
)

display(quality_summary)

# Show actual quality findings for investigation.
quality_findings = silver.filter(
    (F.size("quality_issue_codes") > 0) | F.col("has_rescued_data")
).select(
    "provider",
    "symbol",
    "bar_interval",
    "bar_timestamp_utc",
    "quality_issue_codes",
    "is_valid",
    "has_rescued_data",
    "_rescued_data",
)

display(quality_findings.limit(100))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. SCD2 history and tracked attributes

# COMMAND ----------

# Report the current distribution of historical versions.
# This is informational: historical versions are expected after corrections.

version_summary = (
    silver.groupBy("provider")
    .agg(
        F.count("*").alias("total_versions"),
        F.count_if(F.col("__END_AT").isNull()).alias("current_versions"),
        F.count_if(F.col("__END_AT").isNotNull()).alias("historical_versions"),
    )
    .orderBy("provider")
)

display(version_summary)

# Display sample historical versions, if any.
historical_samples = (
    silver.filter(F.col("__END_AT").isNotNull())
    .select(
        *BUSINESS_KEY,
        *TRACKED_MARKET_COLUMNS,
        "ingested_at_utc",
        "bronze_ingested_at_utc",
        "__START_AT",
        "__END_AT",
    )
    .orderBy("__START_AT")
)

display(historical_samples.limit(100))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11. Intermediate-table architecture check

# COMMAND ----------

intermediate_exists = spark.catalog.tableExists(INTERMEDIATE_TABLE_NAME)

validate(
    "No persisted Silver intermediate source table",
    not intermediate_exists,
    (
        f"Unexpected table exists: {INTERMEDIATE_TABLE_NAME}"
        if intermediate_exists
        else "Standardized source is a temporary view"
    ),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 12. Validation results

# COMMAND ----------

summary_df = spark.createDataFrame(validation_results)

display(summary_df)

total_checks = len(validation_results)
passed_checks = sum(1 for result in validation_results if result["status"] == "PASS")
failed_checks = total_checks - passed_checks

print("=" * 70)
print("PHASE 4 SILVER VALIDATION SUMMARY")
print("=" * 70)
print(f"Total checks: {total_checks}")
print(f"Passed: {passed_checks}")
print(f"Failed: {failed_checks}")
print(f"Silver target: {TABLE_NAME}")
print(f"Total SCD2 versions: {total_versions:,}")
print(f"Current versions: {current_count:,}")
print(f"Historical versions: {historical_count:,}")

if failed_checks:
    failed_results = [
        result for result in validation_results if result["status"] == "FAIL"
    ]

    for result in failed_results:
        print(f"FAILED: {result['check']} — {result['details']}")

    raise AssertionError(
        f"Phase 4 validation failed: {failed_checks} of {total_checks} checks."
    )

print("Phase 4 Silver validation completed successfully.")
