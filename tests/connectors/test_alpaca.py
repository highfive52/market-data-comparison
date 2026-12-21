"""Tests for the Alpaca historical market-data connector."""

from datetime import date, datetime
from unittest.mock import Mock

import pandas as pd
import pytest
from alpaca.data.enums import Adjustment, DataFeed
from alpaca.data.timeframe import TimeFrame

from market_data_comparison.connectors import AlpacaConnector


@pytest.fixture
def client() -> Mock:
    """Provide a mocked Alpaca historical data client."""
    return Mock()


@pytest.fixture
def connector(client: Mock) -> AlpacaConnector:
    """Provide an Alpaca connector with a mocked client."""
    return AlpacaConnector(client)


def test_get_bars_for_day_returns_provider_data(
    connector: AlpacaConnector,
    client: Mock,
) -> None:
    """Return the DataFrame supplied by Alpaca without normalization."""
    expected = pd.DataFrame(
        {
            "open": [100.0],
            "high": [102.0],
            "low": [99.0],
            "close": [101.0],
            "volume": [500],
        }
    )

    client.get_stock_bars.return_value.df = expected

    result = connector.get_bars_for_day(
        symbols=["AAPL", "MSFT"],
        trading_date=date(2026, 12, 18),
    )

    pd.testing.assert_frame_equal(result, expected)
    client.get_stock_bars.assert_called_once()


def test_request_uses_expected_symbols_and_settings(
    connector: AlpacaConnector,
    client: Mock,
) -> None:
    """Request one-minute raw IEX bars for normalized symbols."""
    client.get_stock_bars.return_value.df = pd.DataFrame()

    connector.get_bars_for_day(
        symbols=[" aapl ", "msft"],
        trading_date=date(2026, 12, 18),
    )

    request = client.get_stock_bars.call_args.args[0]

    assert request.symbol_or_symbols == ["AAPL", "MSFT"]
    assert request.timeframe.amount == 1
    assert request.timeframe.unit == TimeFrame.Minute.unit
    assert request.feed == DataFeed.IEX
    assert request.adjustment == Adjustment.RAW
    assert request.limit == 10000


def test_request_uses_new_york_calendar_day(
    connector: AlpacaConnector,
    client: Mock,
) -> None:
    """Convert New York midnight boundaries to UTC."""
    client.get_stock_bars.return_value.df = pd.DataFrame()

    connector.get_bars_for_day(
        symbols=["AAPL"],
        trading_date=date(2026, 12, 18),
    )

    request = client.get_stock_bars.call_args.args[0]

    assert request.start == datetime(2026, 12, 18, 5)
    assert request.end == datetime(2026, 12, 19, 5)


@pytest.mark.parametrize(
    "symbols",
    [
        [],
        [""],
        [" ", "  "],
    ],
)
def test_rejects_empty_or_invalid_symbols(
    connector: AlpacaConnector,
    symbols: list[str],
) -> None:
    """Reject an empty symbol list or blank symbol values."""
    with pytest.raises(ValueError, match="At least one valid symbol"):
        connector.get_bars_for_day(
            symbols=symbols,
            trading_date=date(2026, 12, 18),
        )


def test_empty_provider_response_is_returned(
    connector: AlpacaConnector,
    client: Mock,
) -> None:
    """Return an empty DataFrame without inventing observations."""
    expected = pd.DataFrame()
    client.get_stock_bars.return_value.df = expected

    result = connector.get_bars_for_day(
        symbols=["AAPL"],
        trading_date=date(2026, 12, 18),
    )

    pd.testing.assert_frame_equal(result, expected)
