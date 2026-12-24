"""SEC EDGAR filing discovery and document landing job."""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

from market_data_comparison.connectors import SecConnector
from market_data_comparison.ingestion.sec.document_service import SecDocumentService
from market_data_comparison.ingestion.sec.filing_service import SecFilingService

logger = logging.getLogger(__name__)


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


def run_ingestion(
    symbols: list[str],
    volume_path: Path,
    sec_user_agent: str,
) -> dict[str, int]:
    """Discover and land the latest 10-K and 10-Q filings for each symbol."""
    connector = SecConnector(user_agent=sec_user_agent)
    filing_service = SecFilingService(connector)
    document_service = SecDocumentService(connector, volume_path)

    summary = {
        "symbols_attempted": 0,
        "filings_discovered": 0,
        "downloaded": 0,
        "already_present": 0,
        "failures": 0,
    }
    failures: list[str] = []

    for symbol in symbols:
        summary["symbols_attempted"] += 1
        logger.info("Discovering SEC filings for %s", symbol)

        try:
            filings = filing_service.get_latest_filings(symbol)
        except Exception as exc:
            summary["failures"] += 1
            failures.append(f"{symbol}: filing discovery failed: {exc}")
            logger.exception("Filing discovery failed for %s", symbol)
            continue

        summary["filings_discovered"] += len(filings)
        logger.info("Discovered %d filings for %s", len(filings), symbol)

        for filing in filings:
            try:
                result = document_service.download_filing(filing)

                if result.status == "DOWNLOADED":
                    summary["downloaded"] += 1
                elif result.status == "ALREADY_PRESENT":
                    summary["already_present"] += 1
                else:
                    raise ValueError(f"Unexpected document status: {result.status}")

                logger.info(
                    "%s %s %s: %s (%s)",
                    filing.ticker,
                    filing.form,
                    filing.accession_number,
                    result.status,
                    result.source_file_path,
                )

            except Exception as exc:
                summary["failures"] += 1
                failures.append(
                    f"{filing.ticker} {filing.form} {filing.accession_number}: {exc}"
                )
                logger.exception(
                    "Failed to land %s filing %s for %s",
                    filing.form,
                    filing.accession_number,
                    filing.ticker,
                )

    logger.info("SEC ingestion summary: %s", summary)

    if failures:
        failure_details = "\n".join(f"- {failure}" for failure in failures)
        raise RuntimeError(
            f"SEC ingestion completed with {len(failures)} failure(s):\n"
            f"{failure_details}"
        )

    return summary


def main() -> None:
    """Run SEC filing ingestion from command-line arguments."""
    parser = argparse.ArgumentParser(
        description="Discover and land the latest SEC 10-K and 10-Q filings."
    )
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", default="bronze")
    parser.add_argument("--volume", default="raw_market_data")
    parser.add_argument("--symbols", type=parse_symbols, required=True)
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

    volume_path = Path("/Volumes") / args.catalog / args.schema / args.volume

    logger.info("SEC filing landing destination: %s", volume_path)

    run_ingestion(
        symbols=args.symbols,
        volume_path=volume_path,
        sec_user_agent=args.sec_user_agent,
    )


if __name__ == "__main__":
    main()
