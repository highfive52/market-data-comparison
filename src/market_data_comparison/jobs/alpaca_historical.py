"""Databricks job for landing Alpaca historical bars."""

import argparse
import json
from datetime import UTC, date, datetime
from pathlib import Path
from uuid import uuid4

import pandas as pd
from alpaca.data.historical import StockHistoricalDataClient
from databricks.sdk.runtime import dbutils

from market_data_comparison.connectors import AlpacaConnector


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()

    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", default="bronze")
    parser.add_argument("--volume", default="raw_market_data")
    parser.add_argument("--trading-date", required=True)
    parser.add_argument("--symbols", required=True)
    parser.add_argument("--secret-scope", required=True)
    parser.add_argument("--api-key-secret", required=True)
    parser.add_argument("--secret-key-secret", required=True)

    return parser.parse_args()


def main() -> None:
    args = parse_args()

    trading_date = date.fromisoformat(args.trading_date)
    symbols = json.loads(args.symbols)

    if not isinstance(symbols, list) or not all(
        isinstance(symbol, str) and symbol.strip() for symbol in symbols
    ):
        raise ValueError("--symbols must be a JSON array of non-empty strings.")

    api_key = dbutils.secrets.get(
        scope=args.secret_scope,
        key=args.api_key_secret,
    )
    secret_key = dbutils.secrets.get(
        scope=args.secret_scope,
        key=args.secret_key_secret,
    )

    client = StockHistoricalDataClient(
        api_key=api_key,
        secret_key=secret_key,
    )

    connector = AlpacaConnector(client)

    bars = connector.get_bars_for_day(
        symbols=symbols,
        trading_date=trading_date,
    )

    if bars.empty:
        raise RuntimeError(f"Alpaca returned no bars for {trading_date}.")

    if isinstance(bars.index, pd.MultiIndex):
        bars = bars.reset_index()
    else:
        bars = bars.reset_index(names="timestamp")

    ingestion_run_id = str(uuid4())
    ingested_at_utc = datetime.now(UTC)

    bars["provider"] = "alpaca"
    bars["feed"] = "iex"
    bars["adjustment"] = "raw"
    bars["interval"] = "1m"
    bars["trading_date"] = trading_date.isoformat()
    bars["ingestion_run_id"] = ingestion_run_id
    bars["ingested_at_utc"] = ingested_at_utc

    volume_path = Path("/Volumes") / args.catalog / args.schema / args.volume

    output_dir = (
        volume_path / "provider=alpaca" / f"ingestion_run_id={ingestion_run_id}"
    )
    output_dir.mkdir(parents=True, exist_ok=False)

    output_path = output_dir / "data.parquet"
    bars.to_parquet(output_path, index=False)

    print(f"Ingestion run: {ingestion_run_id}")
    print(f"Trading date: {trading_date}")
    print(f"Rows landed: {len(bars)}")
    print(f"Symbols: {sorted(bars['symbol'].unique().tolist())}")
    print(f"Output: {output_path}")


if __name__ == "__main__":
    main()
