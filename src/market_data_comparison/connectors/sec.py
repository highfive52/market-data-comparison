"""SEC EDGAR API connector."""

from __future__ import annotations

import re
import time
from email.utils import parsedate_to_datetime
from typing import Any, ClassVar
from urllib.parse import quote

import requests


class SecConnector:
    """Lightweight HTTP client for SEC EDGAR data."""

    BASE_URL = "https://www.sec.gov"
    DATA_URL = "https://data.sec.gov"

    RETRYABLE_STATUS_CODES: ClassVar[set[int]] = {429, 500, 502, 503, 504}

    def __init__(
        self,
        user_agent: str,
        session: requests.Session | None = None,
        timeout: float = 30.0,
        max_retries: int = 3,
        min_request_interval: float = 0.11,
    ) -> None:
        if not user_agent or not user_agent.strip():
            raise ValueError("A descriptive SEC User-Agent is required.")
        if timeout <= 0:
            raise ValueError("timeout must be greater than zero.")
        if max_retries < 0:
            raise ValueError("max_retries cannot be negative.")
        if min_request_interval < 0:
            raise ValueError("min_request_interval cannot be negative.")

        self.session = session if session is not None else requests.Session()
        self.timeout = timeout
        self.max_retries = max_retries
        self.min_request_interval = min_request_interval
        self._last_request_at = 0.0
        self._ticker_to_cik: dict[str, str] | None = None

        self.headers = {
            "User-Agent": user_agent.strip(),
            "Accept-Encoding": "gzip, deflate",
        }

    def fetch_company_tickers(self) -> dict[str, str]:
        """Return an uppercase ticker-to-zero-padded-CIK mapping."""
        response = self._get(f"{self.BASE_URL}/files/company_tickers.json")
        payload = response.json()

        if not isinstance(payload, dict):
            raise TypeError("Unexpected SEC company ticker response.")

        mapping: dict[str, str] = {}
        for company in payload.values():
            if not isinstance(company, dict):
                continue

            ticker = company.get("ticker")
            cik = company.get("cik_str")

            if ticker and cik is not None:
                mapping[str(ticker).upper()] = str(cik).zfill(10)

        self._ticker_to_cik = mapping
        return mapping

    def get_cik_for_ticker(self, ticker: str) -> str:
        """Resolve a ticker to its zero-padded SEC CIK."""
        if not ticker or not ticker.strip():
            raise ValueError("ticker cannot be empty.")

        if self._ticker_to_cik is None:
            self.fetch_company_tickers()

        normalized_ticker = ticker.strip().upper()
        try:
            return self._ticker_to_cik[normalized_ticker]
        except KeyError as exc:
            raise ValueError(
                f"No SEC CIK found for ticker: {normalized_ticker}"
            ) from exc

    def fetch_submissions(self, cik: str) -> dict[str, Any]:
        """Fetch the SEC submissions record for a company."""
        normalized_cik = self._normalize_cik(cik)
        url = f"{self.DATA_URL}/submissions/CIK{normalized_cik}.json"
        payload = self._get(url).json()

        if not isinstance(payload, dict):
            raise TypeError("Unexpected SEC submissions response.")

        return payload

    def fetch_document(
        self,
        cik: str,
        accession_number: str,
        document: str,
    ) -> bytes:
        """Download a primary filing document from the SEC archive."""
        normalized_cik = self._normalize_cik(cik)

        if not re.fullmatch(r"\d{10}-\d{2}-\d{6}", accession_number):
            raise ValueError(
                "accession_number must use the SEC accession number format."
            )

        if (
            not document
            or document in {".", ".."}
            or "/" in document
            or "\\" in document
        ):
            raise ValueError("document must be a filename, not a path.")

        archive_cik = str(int(normalized_cik))
        accession_path = accession_number.replace("-", "")
        document_path = quote(document, safe=".-_")

        url = (
            f"{self.BASE_URL}/Archives/edgar/data/"
            f"{archive_cik}/{accession_path}/{document_path}"
        )
        return self._get(url).content

    @staticmethod
    def _normalize_cik(cik: str) -> str:
        """Validate and zero-pad a CIK to ten digits."""
        if not cik or not cik.strip() or not cik.strip().isdigit():
            raise ValueError("CIK must contain digits only.")

        normalized = cik.strip()
        if len(normalized) > 10:
            raise ValueError("CIK cannot exceed ten digits.")

        return normalized.zfill(10)

    def _get(self, url: str) -> requests.Response:
        """Perform a rate-limited GET with bounded transient-error retries."""
        for attempt in range(self.max_retries + 1):
            self._wait_for_rate_limit()

            try:
                response = self.session.get(
                    url,
                    headers=self.headers,
                    timeout=self.timeout,
                )
            except requests.RequestException:
                if attempt == self.max_retries:
                    raise

                time.sleep(0.5 * (2**attempt))
                continue

            if response.status_code in self.RETRYABLE_STATUS_CODES:
                if attempt == self.max_retries:
                    response.raise_for_status()

                retry_after = self._retry_after_seconds(response)
                delay = retry_after if retry_after is not None else 0.5 * (2**attempt)
                time.sleep(delay)
                continue

            response.raise_for_status()
            return response

        raise RuntimeError("SEC request exhausted its retry attempts.")

    def _wait_for_rate_limit(self) -> None:
        """Keep requests from this connector instance below ten per second."""
        elapsed = time.monotonic() - self._last_request_at
        remaining = self.min_request_interval - elapsed

        if remaining > 0:
            time.sleep(remaining)

        self._last_request_at = time.monotonic()

    @staticmethod
    def _retry_after_seconds(response: requests.Response) -> float | None:
        """Read Retry-After as seconds or an HTTP date."""
        value = response.headers.get("Retry-After")
        if not value:
            return None

        try:
            return max(0.0, float(value))
        except ValueError:
            try:
                retry_at = parsedate_to_datetime(value)
                return max(0.0, retry_at.timestamp() - time.time())
            except (TypeError, ValueError, OverflowError):
                return None
