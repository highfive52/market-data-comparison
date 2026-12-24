"""SEC filing document download and Volume landing service."""

import hashlib
from dataclasses import dataclass
from pathlib import Path

from market_data_comparison.connectors import SecConnector
from market_data_comparison.ingestion.sec.models import SecFiling


@dataclass(frozen=True)
class SecDocumentResult:
    """Result of landing an SEC filing document."""

    source_file_path: Path
    source_checksum: str
    status: str


class SecDocumentService:
    """Download and land original SEC filing documents."""

    def __init__(
        self,
        connector: SecConnector,
        volume_path: Path,
    ) -> None:
        self.connector = connector
        self.volume_path = volume_path

    def download_filing(self, filing: SecFiling) -> SecDocumentResult:
        """Download and land a filing only when it is not already present."""
        accession_path = filing.accession_number.replace("-", "")

        output_dir = (
            self.volume_path
            / "provider=sec"
            / f"cik={filing.cik}"
            / f"form={filing.form}"
            / f"accession={accession_path}"
        )

        output_path = output_dir / "filing.html"

        # The deterministic filing path is our initial idempotency check.
        if output_path.exists():
            existing_bytes = output_path.read_bytes()

            if not existing_bytes:
                raise RuntimeError(f"Existing filing document is empty: {output_path}")

            return SecDocumentResult(
                source_file_path=output_path,
                source_checksum=hashlib.sha256(existing_bytes).hexdigest(),
                status="ALREADY_PRESENT",
            )

        document_bytes = self.connector.fetch_document(
            cik=filing.cik,
            accession_number=filing.accession_number,
            document=filing.primary_document,
        )

        if not document_bytes:
            raise ValueError(
                f"SEC returned an empty document for {filing.accession_number}."
            )

        checksum = hashlib.sha256(document_bytes).hexdigest()

        output_dir.mkdir(parents=True, exist_ok=True)
        temporary_path = output_dir / "filing.html.tmp"

        try:
            temporary_path.write_bytes(document_bytes)
            temporary_path.replace(output_path)
        finally:
            temporary_path.unlink(missing_ok=True)

        return SecDocumentResult(
            source_file_path=output_path,
            source_checksum=checksum,
            status="DOWNLOADED",
        )
