"""Databricks job for landing Yahoo historical bars."""

import argparse
import json
from datetime import UTC, date, datetime
from pathlib import Path
from uuid import uuid4

import pandas as pd

from market_data_comparison.connectors import YahooConnector


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()

    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", default="bronze")
    parser.add_argument("--volume", default="raw_market_data")
    parser.add_argument("--start-date", required=True)
    parser.add_argument("--end-date", required=True)
    parser.add_argument("--symbols", required=True)
    parser.add_argument("--interval", default="1m")

    return parser.parse_args()


def main() -> None:
    args = parse_args()

    start_date = date.fromisoformat(args.start_date)
    end_date = date.fromisoformat(args.end_date)

    if start_date >= end_date:
        raise ValueError("--start-date must be earlier than --end-date.")

    symbols = json.loads(args.symbols)

    if not isinstance(symbols, list) or not all(
        isinstance(symbol, str) and symbol.strip() for symbol in symbols
    ):
        raise ValueError("--symbols must be a JSON array of non-empty strings.")

    ingestion_run_id = str(uuid4())
    ingested_at_utc = datetime.now(UTC)

    connector = YahooConnector()

    symbol_frames: list[pd.DataFrame] = []

    for symbol in symbols:
        print(f"Fetching Yahoo data for {symbol}...")

        bars = connector.get_historical_bars(
            symbol=symbol,
            start_date=start_date.isoformat(),
            end_date=end_date.isoformat(),
            interval=args.interval,
        )

        if bars.empty:
            print(f"No data returned for {symbol}.")
            continue

        bars["symbol"] = symbol
        bars["interval"] = args.interval
        bars["ingestion_run_id"] = ingestion_run_id
        bars["ingested_at_utc"] = ingested_at_utc

        symbol_frames.append(bars)

        print(f"Rows returned: {len(bars)}")

    if not symbol_frames:
        raise RuntimeError("Yahoo ingestion completed without returning any data.")

    combined_bars = pd.concat(symbol_frames, ignore_index=True)

    # Derive the trading date for landing organization without changing
    # the provider's original Datetime column.
    combined_bars["trading_date"] = (
        combined_bars["Datetime"].dt.tz_convert("America/New_York").dt.date.astype(str)
    )

    combined_bars["provider"] = "yahoo"

    volume_path = Path("/Volumes") / args.catalog / args.schema / args.volume

    output_root = (
        volume_path / "provider=yahoo" / f"ingestion_run_id={ingestion_run_id}"
    )
    output_root.mkdir(parents=True, exist_ok=False)

    rows_landed = 0
    files_written = 0

    for trading_date, date_bars in combined_bars.groupby("trading_date"):
        output_dir = output_root / f"trading_date={trading_date}"
        output_dir.mkdir(parents=True, exist_ok=False)

        output_path = output_dir / "data.parquet"

        date_bars.drop(columns=["trading_date"]).to_parquet(
            output_path,
            index=False,
        )

        rows_landed += len(date_bars)
        files_written += 1

        print(f"Landed {len(date_bars)} rows to {output_path}")

    print(f"Ingestion run: {ingestion_run_id}")
    print(f"Date range: {start_date} to {end_date}")
    print(f"Rows landed: {rows_landed}")
    print(f"Files written: {files_written}")
    print(f"Symbols: {sorted(combined_bars['symbol'].unique().tolist())}")
    print(f"Output: {output_root}")


if __name__ == "__main__":
    main()
