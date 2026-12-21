"""Yahoo Finance historical market data connector."""

import pandas as pd
import yfinance as yf


class YahooConnector:
    """Retrieve provider-native historical market data from Yahoo Finance."""

    def get_historical_bars(
        self,
        symbol: str,
        start_date: str,
        end_date: str,
        interval: str = "1m",
    ) -> pd.DataFrame:
        """Retrieve historical bars for a symbol."""

        history = yf.Ticker(symbol).history(
            start=start_date,
            end=end_date,
            interval=interval,
            auto_adjust=False,
            actions=True,
            prepost=False,
        )

        if history.empty:
            return history

        if history.index.tz is None:
            raise ValueError(f"Yahoo returned timezone-naive timestamps for {symbol}.")

        return history.rename_axis("Datetime").reset_index()
