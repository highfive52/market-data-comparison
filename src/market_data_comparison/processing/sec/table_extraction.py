"""Structured table extraction for SEC filing documents."""

import re
from collections import defaultdict

from docling.datamodel.document import DoclingDocument

from market_data_comparison.processing.sec.models import (
    SecTableCell,
    SecTableRecord,
)


class SecTableExtractor:
    """Extract structured, retrieval-ready records from SEC filing tables."""

    PROCESSING_VERSION = "1.0"
    MIN_POPULATED_CELLS = 6

    ADMINISTRATIVE_PHRASES = (
        "jurisdiction of incorporation",
        "employer identification no.",
        "address of principal executive offices",
        "title of each class",
        "trading symbol(s)",
        "name of each exchange on which registered",
        "table of contents",
        "exhibit index",
    )

    def extract(self, document: DoclingDocument) -> tuple[SecTableRecord, ...]:
        """Extract table-level and row-level records from a Docling document."""
        records: list[SecTableRecord] = []

        for table in document.tables:
            populated_cells = [
                cell
                for cell in table.data.table_cells
                if cell.text and cell.text.strip()
            ]

            if len(populated_cells) < self.MIN_POPULATED_CELLS:
                continue

            if self._is_administrative(populated_cells):
                continue

            table_ref = str(table.self_ref)
            table_title = self._get_table_title(table)

            rows = self._group_cells_by_row(populated_cells)
            structured_cells = self._convert_cells(populated_cells)

            column_context = self._get_column_context(rows)

            table_content = self._build_table_content(
                table_ref=table_ref,
                table_title=table_title,
                rows=rows,
                column_context=column_context,
            )

            records.append(
                SecTableRecord(
                    table_record_id=self._record_id(table_ref, "table"),
                    table_ref=table_ref,
                    table_title=table_title,
                    record_type="table",
                    content=table_content,
                    cells=structured_cells,
                    source_element_refs=(table_ref,),
                )
            )

            for row_index, row_cells in rows.items():
                row_content = self._build_row_content(
                    table_ref=table_ref,
                    table_title=table_title,
                    row_index=row_index,
                    row_cells=row_cells,
                    column_context=column_context,
                )

                if not row_content:
                    continue

                records.append(
                    SecTableRecord(
                        table_record_id=self._record_id(
                            table_ref,
                            f"row-{row_index}",
                        ),
                        table_ref=table_ref,
                        table_title=table_title,
                        record_type="table_row",
                        content=row_content,
                        cells=self._convert_cells(row_cells),
                        source_element_refs=(table_ref,),
                    )
                )

        return tuple(records)

    @staticmethod
    def _group_cells_by_row(cells: list) -> dict[int, list]:
        """Group populated cells by their starting row position."""
        rows: dict[int, list] = defaultdict(list)

        for cell in cells:
            rows[cell.start_row_offset_idx].append(cell)

        return {
            row_index: sorted(
                row_cells,
                key=lambda cell: cell.start_col_offset_idx,
            )
            for row_index, row_cells in sorted(rows.items())
        }

    @staticmethod
    def _convert_cells(cells: list) -> tuple[SecTableCell, ...]:
        """Convert Docling cells into application-level cell models."""
        return tuple(
            SecTableCell(
                row_index=cell.start_row_offset_idx,
                column_index=cell.start_col_offset_idx,
                text=cell.text.strip(),
                row_span=cell.row_span,
                column_span=cell.col_span,
            )
            for cell in cells
            if cell.text and cell.text.strip()
        )

    @staticmethod
    def _get_table_title(table) -> str | None:
        """Return a table caption when Docling provides one."""
        titles = []

        for caption in table.captions:
            text = getattr(caption, "text", None)

            if text and text.strip():
                titles.append(text.strip())

        return " ".join(titles) or None

    @staticmethod
    def _get_column_context(rows: dict[int, list]) -> str:
        """Build positional context from the first populated table row."""
        if not rows:
            return ""

        header_row = next(iter(rows.values()))

        return " | ".join(
            f"column {cell.start_col_offset_idx}: {cell.text.strip()}"
            for cell in header_row
            if cell.text and cell.text.strip()
        )

    @staticmethod
    def _build_table_content(
        table_ref: str,
        table_title: str | None,
        rows: dict[int, list],
        column_context: str,
    ) -> str:
        """Serialize a complete table while preserving cell positions."""
        parts = [
            f"SEC filing table: {table_title or table_ref}",
        ]

        if column_context:
            parts.append(f"Column context: {column_context}")

        for row_index, cells in rows.items():
            values = " | ".join(
                f"column {cell.start_col_offset_idx}: {cell.text.strip()}"
                for cell in cells
            )
            parts.append(f"Row {row_index}: {values}")

        return "\n".join(parts)

    @staticmethod
    def _build_row_content(
        table_ref: str,
        table_title: str | None,
        row_index: int,
        row_cells: list,
        column_context: str,
    ) -> str:
        """Build a self-contained retrieval record for one table row."""
        values = " | ".join(
            f"column {cell.start_col_offset_idx}: {cell.text.strip()}"
            for cell in row_cells
        )

        if not values:
            return ""

        parts = [
            f"SEC filing table: {table_title or table_ref}",
        ]

        if column_context:
            parts.append(f"Column context: {column_context}")

        parts.append(f"Row {row_index}: {values}")

        return "\n".join(parts)

    @classmethod
    def _is_administrative(cls, cells: list) -> bool:
        """Exclude obvious filing navigation and administrative tables."""
        content = " ".join(cell.text.lower() for cell in cells if cell.text)
        normalized = " ".join(content.split())

        if any(phrase in normalized for phrase in cls.ADMINISTRATIVE_PHRASES):
            return True

        # SEC filing table-of-contents rows commonly contain Item numbers
        # and page references rather than substantive disclosure data.
        has_item_labels = bool(re.search(r"\bitem\s+\d+[a-z]?\.", normalized))
        has_part_labels = bool(re.search(r"\bpart\s+(i|ii|iii|iv)\b", normalized))
        has_page_label = "page" in normalized

        return has_item_labels and has_part_labels and has_page_label

    @staticmethod
    def _record_id(table_ref: str, suffix: str) -> str:
        """Create a deterministic record identifier."""
        normalized_ref = re.sub(r"[^a-zA-Z0-9]+", "-", table_ref).strip("-")
        return f"{normalized_ref}-{suffix}"
