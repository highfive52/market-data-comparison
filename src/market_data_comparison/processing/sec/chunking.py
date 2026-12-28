"""Narrative chunking for SEC filing documents."""

import re

from docling.chunking import HybridChunker
from docling.datamodel.document import DoclingDocument

from market_data_comparison.processing.sec.models import SecNarrativeChunk


class NarrativeChunker:
    """Generate narrative retrieval chunks from a Docling document."""

    PROCESSING_VERSION = "1.0"
    MAX_TOKENS = 400

    def __init__(self) -> None:
        self.chunker = HybridChunker(
            max_tokens=self.MAX_TOKENS,
        )

    def extract(self, document: DoclingDocument) -> tuple[SecNarrativeChunk, ...]:
        """Extract narrative chunks, excluding tables and administrative content."""
        chunks: list[SecNarrativeChunk] = []

        for chunk_index, chunk in enumerate(self.chunker.chunk(document)):
            doc_items = chunk.meta.doc_items

            if any(getattr(item, "label", None) == "table" for item in doc_items):
                continue

            source_refs: list[str] = []
            content = self.chunker.contextualize(chunk).strip()
            content = self._remove_page_footers(content)

            for item in doc_items:
                item_text = getattr(item, "text", "")
                item_ref = getattr(item, "self_ref", None)

                if self._is_page_furniture(item_text):
                    content = content.replace(item_text, "")
                    continue

                if item_ref:
                    source_refs.append(str(item_ref))

            content = re.sub(r"\n{3,}", "\n\n", content).strip()

            if not content or self._is_administrative(content):
                continue

            chunks.append(
                SecNarrativeChunk(
                    chunk_id=f"narrative-{chunk_index:06d}",
                    chunk_index=chunk_index,
                    content=content,
                    section_title=None,
                    section_path=(),
                    source_element_refs=tuple(source_refs),
                )
            )

        return tuple(chunks)

    @staticmethod
    def _is_page_furniture(text: str) -> bool:
        """Identify SEC filing page headers and footers."""
        normalized = " ".join(text.split())

        return bool(
            re.match(
                r"^.+\s+\|\s+\d{4}\s+Form\s+10-[KQ]\s+\|\s+\d+\s*$",
                normalized,
                flags=re.IGNORECASE,
            )
        )

    @staticmethod
    def _is_administrative(content: str) -> bool:
        """Filter obvious filing navigation and administrative material."""
        normalized = " ".join(content.lower().split())

        administrative_phrases = (
            "table of contents",
            "index to financial statements",
            "exhibit index",
            "incorporated by reference",
            "indicate by check mark if the registrant",
        )

        return any(phrase in normalized for phrase in administrative_phrases)

    @staticmethod
    def _remove_page_footers(content: str) -> str:
        """Remove SEC filing page-footer lines from chunk content."""
        footer_pattern = re.compile(
            r"^\s*.+?\s+\|\s+\d{4}\s+Form\s+10-[KQ]\s+\|\s+\d+\s*$",
            re.MULTILINE,
        )

        cleaned = footer_pattern.sub("", content)

        return "\n".join(line for line in cleaned.splitlines() if line.strip()).strip()
