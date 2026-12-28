"""Tests for SEC filing discovery."""

from unittest.mock import Mock

import pytest

from market_data_comparison.ingestion.sec import SecFilingService


@pytest.fixture
def connector():
    mock = Mock()
    mock.get_cik_for_ticker.return_value = "0000320193"
    mock.fetch_submissions.return_value = {
        "name": "Apple Inc.",
        "filings": {
            "recent": {
                "form": ["10-Q", "10-K", "8-K", "10-Q"],
                "accessionNumber": [
                    "0000320193-26-000020",
                    "0000320193-26-000026",
                    "0000320193-26-000030",
                    "0000320193-26-000010",
                ],
                "filingDate": [
                    "2026-07-31",
                    "2026-11-03",
                    "2026-11-05",
                    "2026-04-30",
                ],
                "reportDate": [
                    "2026-06-27",
                    "2026-09-26",
                    "2026-11-05",
                    "2026-03-28",
                ],
                "primaryDocument": [
                    "aapl-20260627.htm",
                    "aapl-20260926.htm",
                    "aapl-8k.htm",
                    "aapl-20260328.htm",
                ],
            }
        },
    }
    return mock


@pytest.fixture
def service(connector):
    return SecFilingService(connector)


def test_get_latest_filings_returns_latest_10k_and_10q(service, connector):
    result = service.get_latest_filings("aapl")

    assert len(result) == 2

    assert result[0].form == "10-K"
    assert result[0].filing_date == "2026-11-03"
    assert result[0].accession_number == "0000320193-26-000026"

    assert result[1].form == "10-Q"
    assert result[1].filing_date == "2026-07-31"
    assert result[1].accession_number == "0000320193-26-000020"

    connector.get_cik_for_ticker.assert_called_once_with("AAPL")
    connector.fetch_submissions.assert_called_once_with("0000320193")


def test_get_latest_filings_normalizes_ticker(service):
    result = service.get_latest_filings(" aapl ")

    assert all(filing.ticker == "AAPL" for filing in result)


def test_get_latest_filings_excludes_unsupported_forms(service):
    result = service.get_latest_filings("AAPL")

    assert all(filing.form in {"10-K", "10-Q"} for filing in result)


def test_get_latest_filings_returns_empty_when_no_supported_filings(
    service,
    connector,
):
    connector.fetch_submissions.return_value = {
        "name": "Apple Inc.",
        "filings": {
            "recent": {
                "form": ["8-K"],
                "accessionNumber": ["0000320193-26-000030"],
                "filingDate": ["2026-11-05"],
                "reportDate": ["2026-11-05"],
                "primaryDocument": ["aapl-8k.htm"],
            }
        },
    }

    assert service.get_latest_filings("AAPL") == []


def test_get_latest_filings_skips_incomplete_records(service, connector):
    connector.fetch_submissions.return_value = {
        "name": "Apple Inc.",
        "filings": {
            "recent": {
                "form": ["10-K"],
                "accessionNumber": [],
                "filingDate": ["2026-11-03"],
                "reportDate": ["2026-09-26"],
                "primaryDocument": ["aapl.htm"],
            }
        },
    }

    assert service.get_latest_filings("AAPL") == []


def test_get_latest_filings_rejects_empty_ticker(service):
    with pytest.raises(ValueError, match="ticker cannot be empty"):
        service.get_latest_filings("  ")


def test_get_latest_filings_rejects_missing_company_name(
    service,
    connector,
):
    connector.fetch_submissions.return_value = {"filings": {"recent": {}}}

    with pytest.raises(ValueError, match="company name"):
        service.get_latest_filings("AAPL")
