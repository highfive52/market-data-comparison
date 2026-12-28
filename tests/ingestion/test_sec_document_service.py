"""Tests for SEC filing document landing."""

import hashlib
from unittest.mock import Mock

import pytest

from market_data_comparison.ingestion.sec import (
    SecDocumentService,
    SecFiling,
)


@pytest.fixture
def connector():
    mock = Mock()
    mock.fetch_document.return_value = b"<html>Apple filing</html>"
    return mock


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


@pytest.fixture
def volume_path(tmp_path):
    return tmp_path / "mdc_dev" / "bronze" / "raw_market_data"


@pytest.fixture
def service(connector, volume_path):
    return SecDocumentService(connector, volume_path)


def test_download_filing_writes_original_document(
    service,
    connector,
    filing,
    volume_path,
):
    result = service.download_filing(filing)

    expected_path = (
        volume_path
        / "provider=sec"
        / "cik=0000320193"
        / "form=10-K"
        / "accession=000032019326000026"
        / "filing.html"
    )

    assert result.source_file_path == expected_path
    assert expected_path.read_bytes() == b"<html>Apple filing</html>"
    assert (
        result.source_checksum
        == hashlib.sha256(b"<html>Apple filing</html>").hexdigest()
    )
    assert result.status == "DOWNLOADED"

    connector.fetch_document.assert_called_once_with(
        cik=filing.cik,
        accession_number=filing.accession_number,
        document=filing.primary_document,
    )


def test_download_filing_skips_existing_document_without_sec_request(
    service,
    filing,
    volume_path,
    connector,
):
    output_path = (
        volume_path
        / "provider=sec"
        / "cik=0000320193"
        / "form=10-K"
        / "accession=000032019326000026"
        / "filing.html"
    )
    output_path.parent.mkdir(parents=True)
    existing_content = b"<html>Apple filing</html>"
    output_path.write_bytes(existing_content)

    result = service.download_filing(filing)

    assert result.status == "ALREADY_PRESENT"
    assert result.source_file_path == output_path
    assert result.source_checksum == hashlib.sha256(existing_content).hexdigest()
    connector.fetch_document.assert_not_called()


def test_download_filing_rejects_empty_existing_document(
    service,
    filing,
    volume_path,
    connector,
):
    output_path = (
        volume_path
        / "provider=sec"
        / "cik=0000320193"
        / "form=10-K"
        / "accession=000032019326000026"
        / "filing.html"
    )
    output_path.parent.mkdir(parents=True)
    output_path.write_bytes(b"")

    with pytest.raises(RuntimeError, match="empty"):
        service.download_filing(filing)

    connector.fetch_document.assert_not_called()


def test_download_filing_rejects_empty_document(
    service,
    filing,
    connector,
):
    connector.fetch_document.return_value = b""

    with pytest.raises(ValueError, match="empty document"):
        service.download_filing(filing)


def test_download_filing_propagates_connector_errors(
    service,
    filing,
    connector,
):
    connector.fetch_document.side_effect = RuntimeError("SEC unavailable")

    with pytest.raises(RuntimeError, match="SEC unavailable"):
        service.download_filing(filing)
