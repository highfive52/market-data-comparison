"""Tests for the SEC EDGAR connector."""

from unittest.mock import Mock, patch

import pytest
import requests

from market_data_comparison.connectors import SecConnector


@pytest.fixture
def session():
    return Mock(spec=requests.Session)


@pytest.fixture
def connector(session):
    return SecConnector(
        user_agent="MarketDataComparison research contact@example.com",
        session=session,
        min_request_interval=0,
    )


def make_response(
    *,
    status_code=200,
    json_data=None,
    content=b"",
    headers=None,
):
    response = Mock(spec=requests.Response)
    response.status_code = status_code
    response.headers = headers or {}
    response.content = content
    response.json.return_value = json_data
    response.raise_for_status.side_effect = (
        requests.HTTPError(f"HTTP {status_code}") if status_code >= 400 else None
    )
    return response


def test_fetch_company_tickers_returns_normalized_mapping(connector, session):
    session.get.return_value = make_response(
        json_data={
            "0": {"ticker": "AAPL", "cik_str": 320193},
            "1": {"ticker": "MSFT", "cik_str": 789019},
        }
    )

    result = connector.fetch_company_tickers()

    assert result == {
        "AAPL": "0000320193",
        "MSFT": "0000789019",
    }


def test_get_cik_for_ticker_normalizes_and_caches_mapping(connector, session):
    session.get.return_value = make_response(
        json_data={"0": {"ticker": "AAPL", "cik_str": 320193}}
    )

    assert connector.get_cik_for_ticker(" aapl ") == "0000320193"
    assert connector.get_cik_for_ticker("AAPL") == "0000320193"
    session.get.assert_called_once()


def test_get_cik_for_unknown_ticker_raises(connector, session):
    session.get.return_value = make_response(json_data={})

    with pytest.raises(ValueError, match="No SEC CIK found"):
        connector.get_cik_for_ticker("UNKNOWN")


def test_fetch_submissions_uses_padded_cik(connector, session):
    payload = {"name": "Apple Inc.", "filings": {"recent": {}}}
    session.get.return_value = make_response(json_data=payload)

    result = connector.fetch_submissions("320193")

    assert result == payload
    assert session.get.call_args.args[0] == (
        "https://data.sec.gov/submissions/CIK0000320193.json"
    )


def test_fetch_document_builds_archive_url(connector, session):
    session.get.return_value = make_response(content=b"<html>Filing</html>")

    result = connector.fetch_document(
        cik="0000320193",
        accession_number="0000320193-26-000001",
        document="aapl-20260926.htm",
    )

    assert result == b"<html>Filing</html>"
    assert session.get.call_args.args[0] == (
        "https://www.sec.gov/Archives/edgar/data/"
        "320193/000032019326000001/aapl-20260926.htm"
    )


@pytest.mark.parametrize("ticker", ["", " ", None])
def test_get_cik_rejects_empty_ticker(connector, ticker):
    with pytest.raises(ValueError, match="ticker cannot be empty"):
        connector.get_cik_for_ticker(ticker)


@pytest.mark.parametrize("cik", ["", "abc", "12345678901"])
def test_fetch_submissions_rejects_invalid_cik(connector, cik):
    with pytest.raises(ValueError, match="CIK"):
        connector.fetch_submissions(cik)


@pytest.mark.parametrize(
    ("accession_number", "document"),
    [
        ("invalid", "filing.htm"),
        ("0000320193-26-000001", "../filing.htm"),
        ("0000320193-26-000001", "folder/filing.htm"),
        ("0000320193-26-000001", ""),
    ],
)
def test_fetch_document_rejects_invalid_inputs(
    connector,
    accession_number,
    document,
):
    with pytest.raises(ValueError):
        connector.fetch_document("320193", accession_number, document)


def test_http_client_error_propagates_without_retry(connector, session):
    session.get.return_value = make_response(status_code=404)

    with pytest.raises(requests.HTTPError):
        connector.fetch_submissions("320193")

    session.get.assert_called_once()


def test_transient_http_error_is_retried(connector, session):
    session.get.side_effect = [
        make_response(status_code=503),
        make_response(json_data={"name": "Apple Inc."}),
    ]

    with patch("market_data_comparison.connectors.sec.time.sleep"):
        result = connector.fetch_submissions("320193")

    assert result == {"name": "Apple Inc."}
    assert session.get.call_count == 2


def test_network_error_is_retried(connector, session):
    session.get.side_effect = [
        requests.ConnectionError("Temporary connection failure"),
        make_response(json_data={"name": "Apple Inc."}),
    ]

    with patch("market_data_comparison.connectors.sec.time.sleep"):
        result = connector.fetch_submissions("320193")

    assert result == {"name": "Apple Inc."}
    assert session.get.call_count == 2


def test_user_agent_is_sent(connector, session):
    session.get.return_value = make_response(json_data={})

    connector.fetch_submissions("320193")

    kwargs = session.get.call_args.kwargs
    assert kwargs["headers"]["User-Agent"] == (
        "MarketDataComparison research contact@example.com"
    )


def test_missing_user_agent_is_rejected():
    with pytest.raises(ValueError, match="User-Agent"):
        SecConnector(user_agent=" ")
