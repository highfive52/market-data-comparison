"""SEC filing document processing data models."""

from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from market_data_comparison.ingestion.sec.models import SecFiling


@dataclass(frozen=True)
class SecSourceDocument:
    """Original SEC filing document and its ingestion metadata."""

    source_file_path: Path
    source_checksum: str


@dataclass(frozen=True)
class SecNarrativeChunk:
    """Narrative retrieval chunk extracted from an SEC filing."""

    chunk_id: str
    chunk_index: int
    content: str
    section_title: str | None
    section_path: tuple[str, ...]
    source_element_refs: tuple[str, ...]


@dataclass(frozen=True)
class SecTableCell:
    """Individual cell within a structured SEC filing table."""

    row_index: int
    column_index: int
    text: str
    row_span: int
    column_span: int


@dataclass(frozen=True)
class SecTableRecord:
    """Structured table-derived retrieval record."""

    table_record_id: str
    table_ref: str
    table_title: str | None
    record_type: Literal["table", "table_row"]
    content: str
    cells: tuple[SecTableCell, ...]
    source_element_refs: tuple[str, ...]


@dataclass(frozen=True)
class SecProcessingMetadata:
    """Metadata identifying a particular document processing execution."""

    processing_version: str
    docling_version: str
    processing_run_id: str


@dataclass(frozen=True)
class SecDocumentProcessingResult:
    """Complete processing output for one SEC filing."""

    source_document: SecSourceDocument
    filing: "SecFiling"
    processing_metadata: SecProcessingMetadata
    narrative_chunks: tuple[SecNarrativeChunk, ...]
    table_records: tuple[SecTableRecord, ...]

    @property
    def narrative_chunk_count(self) -> int:
        """Return the number of narrative chunks."""
        return len(self.narrative_chunks)

    @property
    def table_record_count(self) -> int:
        """Return the number of table records."""
        return len(self.table_records)
