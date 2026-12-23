# ruff: noqa: F821
# pyright: reportUndefinedVariable=false

from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("mdc.catalog")
RAW_SOURCE = f"/Volumes/{CATALOG}/bronze/raw_market_data/provider=yahoo/"


@dp.table(
    name="yahoo_historical_bars",
    comment=(
        "Yahoo historical bars ingested from raw Parquet files. "
        "Provider column names are adapted for Delta compatibility. "
        "Each distinct extraction run is retained."
    ),
)
def yahoo_historical_bars():
    source = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.rescuedDataColumn", "_rescued_data")
        .load(RAW_SOURCE)
        .withColumnRenamed("Adj Close", "adj_close")
        .withColumnRenamed("Stock Splits", "stock_splits")
        .select(
            "*",
            F.col("_metadata.file_path").alias("source_file_path"),
            F.col("_metadata.file_name").alias("source_file_name"),
            F.col("_metadata.file_modification_time").alias(
                "source_file_modification_time"
            ),
        )
        .withColumn("_context_join_key", F.lit(1))
    )

    run_context = (
        spark.read.table("run_context")
        .withColumn("_context_join_key", F.lit(1))
        .select(
            "_context_join_key",
            F.col("ingestion_run_id").alias("bronze_job_run_id"),
            F.col("ingested_at_utc").alias("bronze_ingested_at_utc"),
        )
    )

    return source.join(
        F.broadcast(run_context),
        on="_context_join_key",
        how="inner",
    ).drop("_context_join_key")
