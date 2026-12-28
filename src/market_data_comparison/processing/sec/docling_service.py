"""Docling conversion service for SEC filing documents."""

from pathlib import Path

from docling.datamodel.base_models import InputFormat
from docling.datamodel.document import DoclingDocument
from docling.document_converter import DocumentConverter, HTMLFormatOption

from market_data_comparison.processing.sec.models import SecSourceDocument


class SecDoclingService:
    """Convert original SEC filing documents into Docling documents."""

    def __init__(self) -> None:
        self.converter = DocumentConverter(
            format_options={
                InputFormat.HTML: HTMLFormatOption(),
            }
        )

    def convert(self, source: SecSourceDocument) -> DoclingDocument:
        """Convert an SEC filing document using Docling."""
        source_path = Path(source.source_file_path)

        if not source_path.is_file():
            raise FileNotFoundError(
                f"SEC filing document does not exist: {source_path}"
            )

        if source_path.stat().st_size == 0:
            raise ValueError(f"SEC filing document is empty: {source_path}")

        result = self.converter.convert(source_path)

        if result.document is None:
            raise RuntimeError(f"Docling did not produce a document for: {source_path}")

        return result.document
