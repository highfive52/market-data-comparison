"""AI Search retrieval for SEC filing research."""

from pathlib import Path
from typing import Any

from dotenv import load_dotenv

import streamlit as st

try:
    from connection import get_databricks_credentials
except ImportError:
    from streamlit.connection import get_databricks_credentials

STREAMLIT_DIR = Path(__file__).resolve().parents[1]
load_dotenv(STREAMLIT_DIR / ".env")

ENDPOINT_NAME = "learn_academy_search"
INDEX_NAME = "mdc_dev.silver.sec_retrieval_index"

RESULT_COLUMNS = [
    "record_id",
    "record_type",
    "table_ref",
    "content",
]


def _build_filters(
    tickers: list[str] | None = None,
    forms: list[str] | None = None,
) -> dict[str, Any] | None:
    filters: dict[str, Any] = {}
    if tickers:
        filters["ticker"] = tickers
    if forms:
        filters["form"] = forms
    return filters or None


@st.cache_resource
def get_search_index():
    from databricks.ai_search.client import AISearchClient

    credentials = get_databricks_credentials()
    client = AISearchClient(
        workspace_url=credentials["host"],
        service_principal_client_id=credentials["client_id"],
        service_principal_client_secret=credentials["client_secret"],
        oauth_scopes=[
            "ai-gateway:read",
            "model-serving:read",
            "vector-search:read",
        ],
    )
    return client.get_index(
        endpoint_name=ENDPOINT_NAME,
        index_name=INDEX_NAME,
    )


def search_sec_filings(
    question: str,
    result_limit: int = 10,
    tickers: list[str] | None = None,
    forms: list[str] | None = None,
) -> dict[str, Any]:
    """Retrieve relevant SEC filing records."""
    index = get_search_index()
    kwargs: dict[str, Any] = {
        "query_text": question,
        "columns": RESULT_COLUMNS,
        "num_results": result_limit,
        "query_type": "FULL_TEXT",
        "debug_level": 1,
    }
    filters = _build_filters(tickers=tickers, forms=forms)
    if filters:
        kwargs["filters"] = filters

    return index.similarity_search(**kwargs)
