# ruff: noqa: F821
# pyright: reportUndefinedVariable=false

from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("mdc.catalog")

ALPACA_SOURCE = f"{CATALOG}.bronze.alpaca_historical_bars"
YAHOO_SOURCE = f"{CATALOG}.bronze.yahoo_historical_bars"

SESSION_TIMEZONE = "America/New_York"

TRACK_HISTORY_COLUMNS = [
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


def add_standardized_fields(source):
    """Add common timestamp, session, and data quality fields."""

    local_timestamp = F.from_utc_timestamp(
        F.col("bar_timestamp_utc"),
        SESSION_TIMEZONE,
    )

    local_minutes = F.hour(local_timestamp) * 60 + F.minute(local_timestamp)

    result = (
        source.withColumn("local_timestamp", local_timestamp)
        .withColumn("trading_date", F.to_date(local_timestamp))
        .withColumn(
            "trading_session",
            F.when(
                (local_minutes >= 240) & (local_minutes < 570),
                "pre_market",
            )
            .when(
                (local_minutes >= 570) & (local_minutes < 960),
                "regular",
            )
            .when(
                (local_minutes >= 960) & (local_minutes < 1200),
                "after_hours",
            )
            .otherwise("outside_session"),
        )
        .withColumn(
            "has_rescued_data",
            F.col("_rescued_data").isNotNull(),
        )
        .withColumn(
            "quality_issue_codes",
            F.filter(
                F.array(
                    F.when(
                        F.col("symbol").isNull() | (F.trim(F.col("symbol")) == ""),
                        F.lit("MISSING_SYMBOL"),
                    ),
                    F.when(
                        F.col("bar_timestamp_utc").isNull(),
                        F.lit("MISSING_TIMESTAMP"),
                    ),
                    F.when(
                        F.col("open").isNull()
                        | F.col("high").isNull()
                        | F.col("low").isNull()
                        | F.col("close").isNull(),
                        F.lit("MISSING_OHLC"),
                    ),
                    F.when(
                        F.col("volume").isNull(),
                        F.lit("MISSING_VOLUME"),
                    ),
                    F.when(
                        F.col("volume") < 0,
                        F.lit("NEGATIVE_VOLUME"),
                    ),
                    F.when(
                        (F.col("high") < F.col("low"))
                        | (F.col("high") < F.greatest("open", "close"))
                        | (F.col("low") > F.least("open", "close")),
                        F.lit("INVALID_OHLC_RELATIONSHIP"),
                    ),
                    F.when(
                        F.col("has_rescued_data"),
                        F.lit("RESCUED_DATA_PRESENT"),
                    ),
                ),
                lambda issue: issue.isNotNull(),
            ),
        )
        .withColumn(
            "is_valid",
            F.size("quality_issue_codes") == 0,
        )
    )

    return result


@dp.temporary_view(name="standardized_market_bars")
def standardized_market_bars():
    """Unify and standardize provider observations for AUTO CDC."""

    alpaca = spark.readStream.table(ALPACA_SOURCE).select(
        F.col("provider"),
        F.col("symbol"),
        F.col("interval").alias("bar_interval"),
        F.col("timestamp").cast("timestamp").alias("bar_timestamp_utc"),
        F.col("open").cast("double").alias("open"),
        F.col("high").cast("double").alias("high"),
        F.col("low").cast("double").alias("low"),
        F.col("close").cast("double").alias("close"),
        F.col("volume").cast("double").alias("volume"),
        F.col("trade_count").cast("double").alias("trade_count"),
        F.col("vwap").cast("double").alias("vwap"),
        F.lit(None).cast("double").alias("adj_close"),
        F.lit(None).cast("double").alias("dividends"),
        F.lit(None).cast("double").alias("stock_splits"),
        F.col("feed").alias("provider_feed"),
        F.col("adjustment"),
        F.to_date("trading_date").alias("source_trading_date"),
        F.col("ingestion_run_id"),
        F.col("ingested_at_utc"),
        F.col("bronze_job_run_id"),
        F.col("bronze_ingested_at_utc"),
        F.col("_rescued_data"),
        F.col("source_file_path"),
        F.col("source_file_name"),
        F.col("source_file_modification_time"),
    )

    yahoo = spark.readStream.table(YAHOO_SOURCE).select(
        F.col("provider"),
        F.col("symbol"),
        F.col("interval").alias("bar_interval"),
        F.col("Datetime").cast("timestamp").alias("bar_timestamp_utc"),
        F.col("Open").cast("double").alias("open"),
        F.col("High").cast("double").alias("high"),
        F.col("Low").cast("double").alias("low"),
        F.col("Close").cast("double").alias("close"),
        F.col("Volume").cast("double").alias("volume"),
        F.lit(None).cast("double").alias("trade_count"),
        F.lit(None).cast("double").alias("vwap"),
        F.col("adj_close").cast("double").alias("adj_close"),
        F.col("Dividends").cast("double").alias("dividends"),
        F.col("stock_splits").cast("double").alias("stock_splits"),
        F.lit(None).cast("string").alias("provider_feed"),
        F.lit(None).cast("string").alias("adjustment"),
        F.to_date("trading_date").alias("source_trading_date"),
        F.col("ingestion_run_id"),
        F.col("ingested_at_utc"),
        F.col("bronze_job_run_id"),
        F.col("bronze_ingested_at_utc"),
        F.col("_rescued_data"),
        F.col("source_file_path"),
        F.col("source_file_name"),
        F.col("source_file_modification_time"),
    )

    combined = alpaca.unionByName(yahoo).withColumn(
        "_context_join_key",
        F.lit(1),
    )

    run_context = (
        spark.read.table("run_context")
        .withColumn("_context_join_key", F.lit(1))
        .select(
            "_context_join_key",
            F.col("ingestion_run_id").alias("silver_job_run_id"),
            F.col("ingested_at_utc").alias("silver_ingested_at_utc"),
        )
    )

    combined = combined.join(
        F.broadcast(run_context),
        on="_context_join_key",
        how="inner",
    ).drop("_context_join_key")

    return add_standardized_fields(combined)


dp.create_streaming_table(
    name="silver_market_bars",
    comment=(
        "Unified standardized market bar observations from multiple providers, "
        "maintaining SCD Type 2 history."
    ),
)

dp.create_auto_cdc_flow(
    target="silver_market_bars",
    source="standardized_market_bars",
    keys=[
        "provider",
        "symbol",
        "bar_interval",
        "bar_timestamp_utc",
    ],
    sequence_by=F.struct(
        F.col("ingested_at_utc"),
        F.col("bronze_ingested_at_utc"),
    ),
    stored_as_scd_type=2,
    track_history_column_list=TRACK_HISTORY_COLUMNS,
)
