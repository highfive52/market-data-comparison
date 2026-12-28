"""Answer synthesis over retrieved SEC filing evidence."""

import base64
import json
import os
import time
import urllib.parse
import urllib.request

import pandas as pd
from databricks.sdk import WorkspaceClient
from databricks.sdk.config import Config
from databricks.sdk.service.serving import ChatMessage, ChatMessageRole

import streamlit as st

try:
    from connection import get_databricks_credentials
except ImportError:
    from streamlit.connection import get_databricks_credentials

DEFAULT_SERVING_ENDPOINT = "databricks-meta-llama-3-3-70b-instruct"
DEFAULT_OAUTH_SCOPES = [
    "model-serving",
    "model-serving-inference",
    "ai-gateway",
]
MAX_CONTEXT_CHARS = 36_000
TOKEN_REFRESH_BUFFER_SECONDS = 60


def get_serving_endpoint() -> str:
    endpoint = (os.getenv("DATABRICKS_SERVING_ENDPOINT") or "").strip()
    return endpoint or DEFAULT_SERVING_ENDPOINT


def _mint_scoped_oauth_token(
    host: str,
    client_id: str,
    client_secret: str,
    scopes: list[str],
) -> tuple[str, float]:
    """Mint an OAuth client-credentials token and return (access_token, expires_at)."""
    token_url = f"{host.rstrip('/')}/oidc/v1/token"
    basic = base64.b64encode(f"{client_id}:{client_secret}".encode()).decode()
    body = urllib.parse.urlencode(
        {
            "grant_type": "client_credentials",
            "scope": " ".join(scopes),
        }
    ).encode()
    req = urllib.request.Request(
        token_url,
        data=body,
        headers={
            "Authorization": f"Basic {basic}",
            "Content-Type": "application/x-www-form-urlencoded",
        },
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        payload = json.loads(resp.read().decode())

    expires_in = float(payload.get("expires_in", 3600))
    expires_at = time.time() + max(expires_in - TOKEN_REFRESH_BUFFER_SECONDS, 30.0)
    return payload["access_token"], expires_at


class _ScopedTokenCache:
    """Thread-friendly short-lived cache for fallback OAuth bearer tokens."""

    def __init__(self) -> None:
        self._token: str | None = None
        self._expires_at: float = 0.0
        self._key: tuple[str, str, tuple[str, ...]] | None = None

    def get_token(
        self,
        host: str,
        client_id: str,
        client_secret: str,
        scopes: list[str],
    ) -> str:
        key = (host, client_id, tuple(scopes))
        now = time.time()
        if self._token and self._key == key and now < self._expires_at:
            return self._token

        token, expires_at = _mint_scoped_oauth_token(
            host, client_id, client_secret, scopes
        )
        self._token = token
        self._expires_at = expires_at
        self._key = key
        return token


_TOKEN_CACHE = _ScopedTokenCache()


def _build_workspace_client(
    host: str,
    client_id: str,
    client_secret: str,
    scopes: list[str],
) -> WorkspaceClient:
    try:
        cfg = Config(
            host=host,
            client_id=client_id,
            client_secret=client_secret,
            scopes=scopes,
        )
        return WorkspaceClient(config=cfg)
    except TypeError:
        token = _TOKEN_CACHE.get_token(host, client_id, client_secret, scopes)
        return WorkspaceClient(host=host, token=token)


@st.cache_resource
def get_workspace_client() -> WorkspaceClient:
    creds = get_databricks_credentials()
    host = creds["host"].rstrip("/")
    client_id = creds["client_id"]
    client_secret = creds["client_secret"]
    return _build_workspace_client(host, client_id, client_secret, DEFAULT_OAUTH_SCOPES)


def _clean_cell(row: pd.Series, column: str) -> str:
    if column not in row or pd.isna(row[column]):
        return ""
    return str(row[column]).strip()


def format_evidence_context(
    evidence: pd.DataFrame,
    max_rows: int = 12,
    max_chars: int = MAX_CONTEXT_CHARS,
) -> str:
    """Format top evidence rows into a bounded prompt context."""
    blocks: list[str] = []
    total_chars = 0

    for _, row in evidence.head(max_rows).iterrows():
        record_id = _clean_cell(row, "record_id")
        record_type = _clean_cell(row, "record_type")
        table_ref = _clean_cell(row, "table_ref")
        content = _clean_cell(row, "content")

        block = (
            f"[record_id={record_id} | "
            f"type={record_type} | "
            f"table={table_ref}]\n"
            f"{content}"
        )
        if blocks and total_chars + len(block) > max_chars:
            break

        blocks.append(block)
        total_chars += len(block)

    return "\n\n---\n\n".join(blocks)


def _extract_response_text(response: object) -> str:
    """Extract assistant text across SDK chat/serving response shapes."""
    choices = getattr(response, "choices", None)
    if choices:
        first = choices[0]
        message = getattr(first, "message", None)
        content = getattr(message, "content", None)
        if isinstance(content, str) and content.strip():
            return content.strip()
        if isinstance(content, list):
            parts = [
                part.get("text", "") if isinstance(part, dict) else str(part)
                for part in content
            ]
            joined = "".join(parts).strip()
            if joined:
                return joined

    if hasattr(response, "as_dict"):
        payload = response.as_dict()
        if isinstance(payload, dict):
            payload_choices = payload.get("choices") or []
            if payload_choices:
                msg = payload_choices[0].get("message") or {}
                if isinstance(msg.get("content"), str) and msg["content"].strip():
                    return msg["content"].strip()

    return str(response)


def synthesize_sec_answer(
    question: str,
    evidence: pd.DataFrame,
    endpoint_name: str | None = None,
) -> str:
    """Generate a grounded answer citing retrieved SEC evidence."""
    if evidence.empty:
        return "No filing records were retrieved for that question."

    resolved_endpoint = (endpoint_name or "").strip() or get_serving_endpoint()
    client = get_workspace_client()
    context = format_evidence_context(evidence)

    response = client.serving_endpoints.query(
        name=resolved_endpoint,
        messages=[
            ChatMessage(
                role=ChatMessageRole.SYSTEM,
                content=(
                    "You are a financial research analyst. Answer strictly from "
                    "the provided SEC filing excerpts. Cite record_id values "
                    "inline (e.g., [rec_123]). If figures are missing or "
                    "ambiguous, state what cannot be verified."
                ),
            ),
            ChatMessage(
                role=ChatMessageRole.USER,
                content=f"Question:\n{question}\n\nEvidence:\n{context}",
            ),
        ],
        temperature=0.1,
        max_tokens=1200,
    )

    return _extract_response_text(response)
