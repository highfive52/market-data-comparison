"""SEC filing data models."""

from dataclasses import dataclass


@dataclass(frozen=True)
class SecFiling:
    """Metadata identifying a primary SEC filing document."""

    cik: str
    ticker: str
    company_name: str
    form: str
    accession_number: str
    filing_date: str
    period_of_report: str | None
    primary_document: str
