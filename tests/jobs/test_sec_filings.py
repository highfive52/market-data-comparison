"""Tests for the SEC filing ingestion job."""

import argparse
from unittest.mock import Mock, call, patch

import pytest

from market_data_comparison.ingestion.sec import SecFiling
from market_data_comparison.jobs.sec_filings import parse_symbols, run_ingestion


@pytest.fixture
def filing():
    return SecFiling(
        cik="0000320193",
        ticker="AAPL",
        company_name="Apple Inc.",
        form="10-K",
        accession_number="0000320193-26-000026",
        filing_date="2026-11-03",
        period_of_report="2026-09-26",
        primary_document="aapl-20260926.htm",
    )


def test_parse_symbols_normalizes_tickers():
    assert parse_symbols('["aapl", " msft "]') == ["AAPL", "MSFT"]


@pytest.mark.parametrize(
    "value",
    [
        "not-json",
        "{}",
        "[]",
        '["AAPL", ""]',
        '["AAPL", 123]',
        '["AAPL", "aapl"]',
    ],
)
def test_parse_symbols_rejects_invalid_values(value):
    with pytest.raises(argparse.ArgumentTypeError):
        parse_symbols(value)


@patch("market_data_comparison.jobs.sec_filings.SecConnector")
@patch("market_data_comparison.jobs.sec_filings.SecFilingService")
@patch("market_data_comparison.jobs.sec_filings.SecDocumentService")
def test_run_ingestion_downloads_filings(
    document_service_class,
    filing_service_class,
    connector_class,
    filing,
    tmp_path,
):
    filing_service = filing_service_class.return_value
    filing_service.get_latest_filings.return_value = [filing]

    document_service = document_service_class.return_value
    document_service.download_filing.return_value = Mock(status="DOWNLOADED")

    result = run_ingestion(
        symbols=["AAPL"],
        volume_path=tmp_path,
        sec_user_agent="Test Application test@example.com",
    )

    assert result == {
        "symbols_attempted": 1,
        "filings_discovered": 1,
        "downloaded": 1,
        "already_present": 0,
        "failures": 0,
    }
    connector_class.assert_called_once_with(
        user_agent="Test Application test@example.com"
    )
    filing_service.get_latest_filings.assert_called_once_with("AAPL")
    document_service.download_filing.assert_called_once_with(filing)


@patch("market_data_comparison.jobs.sec_filings.SecConnector")
@patch("market_data_comparison.jobs.sec_filings.SecFilingService")
@patch("market_data_comparison.jobs.sec_filings.SecDocumentService")
def test_run_ingestion_counts_existing_filings(
    document_service_class,
    filing_service_class,
    connector_class,
    filing,
    tmp_path,
):
    filing_service = filing_service_class.return_value
    filing_service.get_latest_filings.return_value = [filing]

    document_service = document_service_class.return_value
    document_service.download_filing.return_value = Mock(status="ALREADY_PRESENT")

    result = run_ingestion(
        symbols=["AAPL"],
        volume_path=tmp_path,
        sec_user_agent="Test Application test@example.com",
    )

    assert result["already_present"] == 1
    assert result["downloaded"] == 0
    assert result["failures"] == 0


@patch("market_data_comparison.jobs.sec_filings.SecConnector")
@patch("market_data_comparison.jobs.sec_filings.SecFilingService")
@patch("market_data_comparison.jobs.sec_filings.SecDocumentService")
def test_run_ingestion_continues_after_filing_failure(
    document_service_class,
    filing_service_class,
    connector_class,
    filing,
    tmp_path,
):
    second_filing = SecFiling(
        cik="0000320193",
        ticker="AAPL",
        company_name="Apple Inc.",
        form="10-Q",
        accession_number="0000320193-26-000020",
        filing_date="2026-07-31",
        period_of_report="2026-06-27",
        primary_document="aapl-20260627.htm",
    )

    filing_service = filing_service_class.return_value
    filing_service.get_latest_filings.return_value = [filing, second_filing]

    document_service = document_service_class.return_value
    document_service.download_filing.side_effect = [
        RuntimeError("SEC unavailable"),
        Mock(status="DOWNLOADED"),
    ]

    with pytest.raises(RuntimeError, match="1 failure"):
        run_ingestion(
            symbols=["AAPL"],
            volume_path=tmp_path,
            sec_user_agent="Test Application test@example.com",
        )

    assert document_service.download_filing.call_args_list == [
        call(filing),
        call(second_filing),
    ]


@patch("market_data_comparison.jobs.sec_filings.SecConnector")
@patch("market_data_comparison.jobs.sec_filings.SecFilingService")
@patch("market_data_comparison.jobs.sec_filings.SecDocumentService")
def test_run_ingestion_continues_after_symbol_failure(
    document_service_class,
    filing_service_class,
    connector_class,
    filing,
    tmp_path,
):
    filing_service = filing_service_class.return_value
    filing_service.get_latest_filings.side_effect = [
        RuntimeError("SEC unavailable"),
        [filing],
    ]

    document_service = document_service_class.return_value
    document_service.download_filing.return_value = Mock(status="DOWNLOADED")

    with pytest.raises(RuntimeError, match="1 failure"):
        run_ingestion(
            symbols=["AAPL", "MSFT"],
            volume_path=tmp_path,
            sec_user_agent="Test Application test@example.com",
        )

    assert filing_service.get_latest_filings.call_args_list == [
        call("AAPL"),
        call("MSFT"),
    ]
    document_service.download_filing.assert_called_once_with(filing)
