"""SEC filing document processing and Silver retrieval corpus job."""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import re
import uuid
from datetime import UTC, date, datetime
from importlib.metadata import version
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    ArrayType,
    DateType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from market_data_comparison.connectors import SecConnector
from market_data_comparison.ingestion.sec.filing_service import SecFilingService
from market_data_comparison.ingestion.sec.models import SecFiling
from market_data_comparison.processing.sec.chunking import NarrativeChunker
from market_data_comparison.processing.sec.docling_service import SecDoclingService
from market_data_comparison.processing.sec.models import SecSourceDocument
from market_data_comparison.processing.sec.table_extraction import SecTableExtractor

logger = logging.getLogger(__name__)

DEFAULT_SYMBOLS = [
    "AAPL",
    "MSFT",
    "NVDA",
    "AMD",
    "META",
    "AMZN",
    "GOOGL",
    "TSLA",
]

PROCESSING_VERSION = "1.0"


def parse_symbols(value: str) -> list[str]:
    """Parse and validate a JSON array of ticker symbols."""
    try:
        symbols = json.loads(value)
    except json.JSONDecodeError as exc:
        raise argparse.ArgumentTypeError("Symbols must be a valid JSON array.") from exc

    if not isinstance(symbols, list) or not symbols:
        raise argparse.ArgumentTypeError("Symbols must be a non-empty JSON array.")

    if not all(isinstance(symbol, str) and symbol.strip() for symbol in symbols):
        raise argparse.ArgumentTypeError("Every symbol must be a non-empty string.")

    normalized = [symbol.strip().upper() for symbol in symbols]

    if len(normalized) != len(set(normalized)):
        raise argparse.ArgumentTypeError("Symbols must not contain duplicates.")

    return normalized


def _validate_identifier(value: str, name: str) -> str:
    """Validate a Unity Catalog identifier component."""
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError(f"Invalid {name}: {value}")

    return value


def _filing_source_path(volume_root: Path, filing: SecFiling) -> Path:
    """Resolve the existing Volume document for a filing."""
    accession_path = filing.accession_number.replace("-", "")

    return (
        volume_root
        / "provider=sec"
        / f"cik={filing.cik}"
        / f"form={filing.form}"
        / f"accession={accession_path}"
        / "filing.html"
    )


def _source_checksum(source_path: Path) -> str:
    """Calculate the SHA-256 checksum of a landed filing."""
    if not source_path.is_file():
        raise FileNotFoundError(f"SEC filing document does not exist: {source_path}")

    if source_path.stat().st_size == 0:
        raise ValueError(f"SEC filing document is empty: {source_path}")

    with source_path.open("rb") as source_file:
        return hashlib.file_digest(source_file, "sha256").hexdigest()


def _record_id(filing: SecFiling, record_key: str) -> str:
    """Create a filing-scoped deterministic record identifier."""
    accession = filing.accession_number.replace("-", "")
    return f"{filing.cik}-{accession}-{record_key}"


def _base_record(
    filing: SecFiling,
    source: SecSourceDocument,
    processing_run_id: str,
    docling_version: str,
    processed_at: datetime,
) -> dict[str, Any]:
    """Build metadata shared by narrative and table records."""
    return {
        "cik": filing.cik,
        "ticker": filing.ticker,
        "company_name": filing.company_name,
        "accession_number": filing.accession_number,
        "form": filing.form,
        "filing_date": date.fromisoformat(filing.filing_date),
        "period_of_report": (
            date.fromisoformat(filing.period_of_report)
            if filing.period_of_report
            else None
        ),
        "source_checksum": source.source_checksum,
        "source_file_path": str(source.source_file_path),
        "processing_version": PROCESSING_VERSION,
        "docling_version": docling_version,
        "processing_run_id": processing_run_id,
        "processed_at": processed_at,
    }


def _build_records(
    filing: SecFiling,
    source: SecSourceDocument,
    narrative_chunks: tuple,
    table_records: tuple,
    processing_run_id: str,
    docling_version: str,
    processed_at: datetime,
) -> list[dict[str, Any]]:
    """Convert processing outputs into Silver table records."""
    base = _base_record(
        filing=filing,
        source=source,
        processing_run_id=processing_run_id,
        docling_version=docling_version,
        processed_at=processed_at,
    )

    records: list[dict[str, Any]] = []

    for chunk in narrative_chunks:
        records.append(
            {
                **base,
                "record_id": _record_id(filing, chunk.chunk_id),
                "content_type": "narrative",
                "content": chunk.content,
                "section_title": chunk.section_title,
                "section_path": list(chunk.section_path),
                "chunk_index": chunk.chunk_index,
                "table_ref": None,
                "table_title": None,
                "record_type": None,
                "source_element_refs": list(chunk.source_element_refs),
            }
        )

    for table_record in table_records:
        records.append(
            {
                **base,
                "record_id": _record_id(
                    filing,
                    table_record.table_record_id,
                ),
                "content_type": "table",
                "content": table_record.content,
                "section_title": None,
                "section_path": [],
                "chunk_index": None,
                "table_ref": table_record.table_ref,
                "table_title": table_record.table_title,
                "record_type": table_record.record_type,
                "source_element_refs": list(table_record.source_element_refs),
            }
        )

    return records


def _silver_schema() -> StructType:
    """Return the explicit schema for the existing Silver table."""
    return StructType(
        [
            StructField("record_id", StringType(), nullable=False),
            StructField("cik", StringType(), nullable=True),
            StructField("ticker", StringType(), nullable=True),
            StructField("company_name", StringType(), nullable=True),
            StructField("accession_number", StringType(), nullable=True),
            StructField("form", StringType(), nullable=True),
            StructField("filing_date", DateType(), nullable=True),
            StructField("period_of_report", DateType(), nullable=True),
            StructField("content_type", StringType(), nullable=True),
            StructField("content", StringType(), nullable=True),
            StructField("section_title", StringType(), nullable=True),
            StructField(
                "section_path",
                ArrayType(StringType()),
                nullable=True,
            ),
            StructField("chunk_index", IntegerType(), nullable=True),
            StructField("table_ref", StringType(), nullable=True),
            StructField("table_title", StringType(), nullable=True),
            StructField("record_type", StringType(), nullable=True),
            StructField(
                "source_checksum",
                StringType(),
                nullable=True,
            ),
            StructField(
                "source_element_refs",
                ArrayType(StringType()),
                nullable=True,
            ),
            StructField("source_file_path", StringType(), nullable=True),
            StructField("processing_version", StringType(), nullable=True),
            StructField("docling_version", StringType(), nullable=True),
            StructField("processing_run_id", StringType(), nullable=True),
            StructField("processed_at", TimestampType(), nullable=True),
        ]
    )


def run_processing(
    symbols: list[str],
    volume_root: Path,
    target_table: str,
    sec_user_agent: str,
) -> dict[str, int]:
    """Process existing SEC Volume documents and merge into Silver."""
    connector = SecConnector(user_agent=sec_user_agent)
    filing_service = SecFilingService(connector)

    docling_service = SecDoclingService()
    narrative_chunker = NarrativeChunker()
    table_extractor = SecTableExtractor()

    processing_run_id = str(uuid.uuid4())
    docling_version = version("docling")
    processed_at = datetime.now(UTC)

    summary = {
        "symbols_attempted": 0,
        "filings_discovered": 0,
        "filings_processed": 0,
        "narrative_chunks": 0,
        "table_records": 0,
        "records_written": 0,
    }

    records: list[dict[str, Any]] = []
    processed_accessions: list[str] = []

    for symbol in symbols:
        summary["symbols_attempted"] += 1
        logger.info("Discovering SEC filing metadata for %s", symbol)

        filings = filing_service.get_latest_filings(symbol)
        summary["filings_discovered"] += len(filings)

        for filing in filings:
            source_path = _filing_source_path(volume_root, filing)
            checksum = _source_checksum(source_path)

            source = SecSourceDocument(
                source_file_path=source_path,
                source_checksum=checksum,
            )

            logger.info(
                "Processing %s %s %s from %s",
                filing.ticker,
                filing.form,
                filing.accession_number,
                source_path,
            )

            document = docling_service.convert(source)
            narrative_chunks = narrative_chunker.extract(document)
            table_records = table_extractor.extract(document)

            filing_records = _build_records(
                filing=filing,
                source=source,
                narrative_chunks=narrative_chunks,
                table_records=table_records,
                processing_run_id=processing_run_id,
                docling_version=docling_version,
                processed_at=processed_at,
            )

            records.extend(filing_records)
            processed_accessions.append(filing.accession_number)

            summary["filings_processed"] += 1
            summary["narrative_chunks"] += len(narrative_chunks)
            summary["table_records"] += len(table_records)

            logger.info(
                "%s %s: %d narrative chunks, %d table records",
                filing.ticker,
                filing.form,
                len(narrative_chunks),
                len(table_records),
            )

    if not records:
        raise RuntimeError(
            "No SEC retrieval records were generated. Silver was not updated."
        )

    spark = SparkSession.builder.getOrCreate()

    source_df = spark.createDataFrame(
        records,
        schema=_silver_schema(),
    )

    target = DeltaTable.forName(spark, target_table)

    (
        target.alias("target")
        .merge(
            source_df.alias("source"),
            "target.record_id = source.record_id",
        )
        .whenMatchedUpdateAll(
            condition=(
                "target.source_checksum <> source.source_checksum "
                "OR target.processing_version <> source.processing_version "
                "OR target.docling_version <> source.docling_version"
            )
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    # Remove records no longer emitted for filings processed in this run.
    # This handles chunk/table record changes between processing versions.
    accession_values = ", ".join(
        f"'{accession}'" for accession in sorted(set(processed_accessions))
    )

    target.delete(
        condition=(
            f"accession_number IN ({accession_values}) "
            f"AND processing_run_id <> '{processing_run_id}'"
        )
    )

    summary["records_written"] = len(records)

    logger.info("SEC document processing summary: %s", summary)

    return summary


def main() -> None:
    """Run SEC document processing from command-line arguments."""
    parser = argparse.ArgumentParser(
        description="Process SEC filings into the Silver retrieval corpus."
    )
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--source-schema", default="bronze")
    parser.add_argument("--volume", default="raw_market_data")
    parser.add_argument("--target-schema", default="silver")
    parser.add_argument(
        "--symbols",
        type=parse_symbols,
        default=DEFAULT_SYMBOLS,
    )
    parser.add_argument(
        "--sec-user-agent",
        required=True,
        help="SEC-compliant User-Agent identifying the application and contact.",
    )

    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )

    catalog = _validate_identifier(args.catalog, "catalog")
    source_schema = _validate_identifier(
        args.source_schema,
        "source schema",
    )
    target_schema = _validate_identifier(
        args.target_schema,
        "target schema",
    )
    volume = _validate_identifier(args.volume, "volume")

    volume_root = Path("/Volumes") / catalog / source_schema / volume
    target_table = f"{catalog}.{target_schema}.sec_retrieval_corpus"

    logger.info("SEC source Volume: %s", volume_root)
    logger.info("Silver target table: %s", target_table)

    run_processing(
        symbols=args.symbols,
        volume_root=volume_root,
        target_table=target_table,
        sec_user_agent=args.sec_user_agent,
    )


if __name__ == "__main__":
    main()
