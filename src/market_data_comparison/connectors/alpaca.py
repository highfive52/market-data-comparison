"""Alpaca historical market-data connector."""

from collections.abc import Sequence
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

import pandas as pd
from alpaca.data.enums import Adjustment, DataFeed
from alpaca.data.historical import StockHistoricalDataClient
from alpaca.data.requests import StockBarsRequest
from alpaca.data.timeframe import TimeFrame

NEW_YORK = ZoneInfo("America/New_York")


class AlpacaConnector:
    """Retrieve provider-native historical bars from Alpaca."""

    def __init__(self, client: StockHistoricalDataClient) -> None:
        self.client = client

    def get_bars_for_day(
        self,
        symbols: Sequence[str],
        trading_date: date,
    ) -> pd.DataFrame:
        """Retrieve one-minute IEX bars for a New York calendar day."""

        normalized_symbols = [symbol.strip().upper() for symbol in symbols]

        if not normalized_symbols or any(not symbol for symbol in normalized_symbols):
            raise ValueError("At least one valid symbol must be provided.")

        start_local = datetime.combine(
            trading_date,
            time.min,
            tzinfo=NEW_YORK,
        )
        end_local = start_local + timedelta(days=1)

        request = StockBarsRequest(
            symbol_or_symbols=list(normalized_symbols),
            timeframe=TimeFrame.Minute,
            start=start_local.astimezone(UTC),
            end=end_local.astimezone(UTC),
            feed=DataFeed.IEX,
            adjustment=Adjustment.RAW,
            limit=10000,
        )

        return self.client.get_stock_bars(request).df
