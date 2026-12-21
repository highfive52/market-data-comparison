# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 3 — Bronze Source Inspection
# MAGIC
# MAGIC **Objective:** Inspect the provider-native Parquet files landed in the Unity Catalog Volume during Phase 2.
# MAGIC
# MAGIC This notebook establishes the source schemas and representative records for the Phase 3 Bronze ingestion design. It does not create or modify any tables.

# ruff: noqa: F821
# pyright: reportMissingImports=false

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configure source locations

# COMMAND ----------

CATALOG = "mdc_dev"
SCHEMA = "bronze"
VOLUME = "raw_market_data"

RAW_VOLUME = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

ALPACA_PATH = f"{RAW_VOLUME}/provider=alpaca/"
YAHOO_PATH = f"{RAW_VOLUME}/provider=yahoo/"

print(f"Raw Volume: {RAW_VOLUME}")
print(f"Alpaca source: {ALPACA_PATH}")
print(f"Yahoo source: {YAHOO_PATH}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Read provider-native Parquet files
# MAGIC
# MAGIC Read all available extraction runs for each provider. No business-level filtering or deduplication is applied.

# COMMAND ----------

alpaca_spark_df = spark.read.parquet(ALPACA_PATH)
yahoo_spark_df = spark.read.parquet(YAHOO_PATH)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Inspect Parquet schemas

# COMMAND ----------

print("Alpaca Parquet schema:")
alpaca_spark_df.printSchema()

print("\nYahoo Parquet schema:")
yahoo_spark_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Inspect representative records

# COMMAND ----------

print("Alpaca sample data:")
display(alpaca_spark_df.limit(10))

# COMMAND ----------

print("Yahoo sample data:")
display(yahoo_spark_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Inspect extraction runs
# MAGIC
# MAGIC Confirm that distinct extraction runs are represented independently in the landed files.

# COMMAND ----------


def display_ingestion_runs(provider_name, dataframe):
    print(f"{provider_name} ingestion runs:")

    display(
        dataframe.groupBy("ingestion_run_id")
        .agg(
            F.count("*").alias("row_count"),
            F.countDistinct("symbol").alias("symbol_count"),
            F.min("ingested_at_utc").alias("first_ingested_at_utc"),
            F.max("ingested_at_utc").alias("last_ingested_at_utc"),
        )
        .orderBy("first_ingested_at_utc")
    )


display_ingestion_runs("Alpaca", alpaca_spark_df)
display_ingestion_runs("Yahoo", yahoo_spark_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Summarize source datasets

# COMMAND ----------


def display_source_summary(provider_name, dataframe):
    print(f"{provider_name} source summary:")

    display(
        dataframe.agg(
            F.count("*").alias("total_rows"),
            F.countDistinct("symbol").alias("distinct_symbols"),
            F.countDistinct("ingestion_run_id").alias("ingestion_runs"),
            F.min("ingested_at_utc").alias("first_ingested_at_utc"),
            F.max("ingested_at_utc").alias("last_ingested_at_utc"),
        )
    )


display_source_summary("Alpaca", alpaca_spark_df)
display_source_summary("Yahoo", yahoo_spark_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Phase 3 inspection results
# MAGIC
# MAGIC Review the output above to establish:
# MAGIC
# MAGIC - Provider-specific Parquet schemas and data types.
# MAGIC - Provider-specific source fields that must be preserved.
# MAGIC - Extraction metadata available in each source.
# MAGIC - Number of landed records and extraction runs.
# MAGIC - Whether multiple extraction runs coexist in the Volume.
# MAGIC
# MAGIC No Bronze tables are created or modified by this notebook.
# MAGIC
# MAGIC **Next step:** Define the provider-specific Bronze ingestion contracts and implement Auto Loader using Lakeflow Declarative Pipelines.
