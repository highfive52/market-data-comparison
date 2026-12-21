"""Tests for the Yahoo Finance historical market-data connector."""

from unittest.mock import Mock

import pandas as pd
import pytest

from market_data_comparison.connectors import YahooConnector


@pytest.fixture
def connector() -> YahooConnector:
    """Provide a Yahoo connector."""
    return YahooConnector()


@pytest.fixture
def yahoo_history() -> pd.DataFrame:
    """Provide a representative Yahoo provider response."""
    timestamps = pd.DatetimeIndex(
        ["2026-12-18 09:30:00", "2026-12-18 09:31:00"],
        tz="America/New_York",
    )

    return pd.DataFrame(
        {
            "Open": [100.0, 101.0],
            "High": [102.0, 103.0],
            "Low": [99.0, 100.0],
            "Close": [101.0, 102.0],
            "Adj Close": [100.5, 101.5],
            "Volume": [500, 600],
            "Dividends": [0.0, 0.0],
            "Stock Splits": [0.0, 0.0],
        },
        index=timestamps,
    )


def test_get_historical_bars_returns_provider_columns(
    connector: YahooConnector,
    monkeypatch: pytest.MonkeyPatch,
    yahoo_history: pd.DataFrame,
) -> None:
    """Preserve Yahoo columns and expose its timestamp as Datetime."""
    ticker = Mock()
    ticker.history.return_value = yahoo_history

    monkeypatch.setattr(
        "market_data_comparison.connectors.yahoo.yf.Ticker",
        lambda symbol: ticker,
    )

    result = connector.get_historical_bars(
        symbol="AAPL",
        start_date="2026-12-18",
        end_date="2026-12-19",
    )

    expected = yahoo_history.rename_axis("Datetime").reset_index()

    pd.testing.assert_frame_equal(result, expected)

    assert "Datetime" in result.columns
    assert "Open" in result.columns
    assert "Adj Close" in result.columns
    assert "Dividends" in result.columns
    assert "Stock Splits" in result.columns


def test_history_request_uses_expected_parameters(
    connector: YahooConnector,
    monkeypatch: pytest.MonkeyPatch,
    yahoo_history: pd.DataFrame,
) -> None:
    """Request unadjusted one-minute regular-session history."""
    ticker = Mock()
    ticker.history.return_value = yahoo_history

    ticker_factory = Mock(return_value=ticker)

    monkeypatch.setattr(
        "market_data_comparison.connectors.yahoo.yf.Ticker",
        ticker_factory,
    )

    connector.get_historical_bars(
        symbol="AAPL",
        start_date="2026-12-18",
        end_date="2026-12-19",
        interval="1m",
    )

    ticker_factory.assert_called_once_with("AAPL")

    ticker.history.assert_called_once_with(
        start="2026-12-18",
        end="2026-12-19",
        interval="1m",
        auto_adjust=False,
        actions=True,
        prepost=False,
    )


def test_empty_history_is_returned(
    connector: YahooConnector,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Return an empty provider response unchanged."""
    expected = pd.DataFrame()
    ticker = Mock()
    ticker.history.return_value = expected

    monkeypatch.setattr(
        "market_data_comparison.connectors.yahoo.yf.Ticker",
        lambda symbol: ticker,
    )

    result = connector.get_historical_bars(
        symbol="AAPL",
        start_date="2026-12-18",
        end_date="2026-12-19",
    )

    pd.testing.assert_frame_equal(result, expected)


def test_rejects_timezone_naive_timestamps(
    connector: YahooConnector,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reject provider timestamps without timezone information."""
    history = pd.DataFrame(
        {"Open": [100.0], "Close": [101.0]},
        index=pd.DatetimeIndex(["2026-12-18 09:30:00"]),
    )

    ticker = Mock()
    ticker.history.return_value = history

    monkeypatch.setattr(
        "market_data_comparison.connectors.yahoo.yf.Ticker",
        lambda symbol: ticker,
    )

    with pytest.raises(
        ValueError,
        match="timezone-naive timestamps",
    ):
        connector.get_historical_bars(
            symbol="AAPL",
            start_date="2026-12-18",
            end_date="2026-12-19",
        )


def test_provider_errors_propagate(
    connector: YahooConnector,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Propagate Yahoo provider errors to the calling job."""
    ticker = Mock()
    ticker.history.side_effect = RuntimeError("Provider unavailable")

    monkeypatch.setattr(
        "market_data_comparison.connectors.yahoo.yf.Ticker",
        lambda symbol: ticker,
    )

    with pytest.raises(RuntimeError, match="Provider unavailable"):
        connector.get_historical_bars(
            symbol="AAPL",
            start_date="2026-12-18",
            end_date="2026-12-19",
        )
