"""SEC filing discovery service."""

from market_data_comparison.connectors import SecConnector
from market_data_comparison.ingestion.sec.models import SecFiling


class SecFilingService:
    """Discover the latest supported SEC filings for a company."""

    SUPPORTED_FORMS = ("10-K", "10-Q")

    def __init__(self, connector: SecConnector) -> None:
        self.connector = connector

    def get_latest_filings(self, ticker: str) -> list[SecFiling]:
        """Return the latest 10-K and 10-Q filings for a ticker."""
        normalized_ticker = ticker.strip().upper()

        if not normalized_ticker:
            raise ValueError("ticker cannot be empty.")

        cik = self.connector.get_cik_for_ticker(normalized_ticker)
        submissions = self.connector.fetch_submissions(cik)

        company_name = submissions.get("name")
        if not isinstance(company_name, str) or not company_name.strip():
            raise ValueError("SEC submissions response is missing company name.")

        recent = submissions.get("filings", {}).get("recent", {})
        if not isinstance(recent, dict):
            raise TypeError("SEC submissions response has invalid recent filings.")

        forms = recent.get("form", [])
        accessions = recent.get("accessionNumber", [])
        filing_dates = recent.get("filingDate", [])
        report_dates = recent.get("reportDate", [])
        documents = recent.get("primaryDocument", [])

        latest_by_form: dict[str, SecFiling] = {}

        for index, form in enumerate(forms):
            if form not in self.SUPPORTED_FORMS:
                continue

            try:
                accession = accessions[index]
                filing_date = filing_dates[index]
                document = documents[index]
                report_date = report_dates[index] or None
            except IndexError:
                continue

            if not accession or not filing_date or not document:
                continue

            filing = SecFiling(
                cik=cik,
                ticker=normalized_ticker,
                company_name=company_name.strip(),
                form=form,
                accession_number=accession,
                filing_date=filing_date,
                period_of_report=report_date,
                primary_document=document,
            )

            existing = latest_by_form.get(form)

            if existing is None or filing.filing_date > existing.filing_date:
                latest_by_form[form] = filing

        return sorted(
            latest_by_form.values(),
            key=lambda filing: filing.filing_date,
            reverse=True,
        )
