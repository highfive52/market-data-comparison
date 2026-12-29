"""Databricks connection and configuration utilities."""

import os
from pathlib import Path
from urllib.parse import urlparse

from databricks import sql
from databricks.sdk.core import Config, oauth_service_principal
from dotenv import load_dotenv

import streamlit as st

APP_DIR = Path(__file__).resolve().parent
load_dotenv(APP_DIR / ".env")

CONNECTION_VARIABLES = [
    "DATABRICKS_HOST",
    "DATABRICKS_HTTP_PATH",
    "DATABRICKS_CLIENT_ID",
    "DATABRICKS_CLIENT_SECRET",
]

REQUIRED_VARIABLES = [
    *CONNECTION_VARIABLES,
    "DATABRICKS_SERVING_ENDPOINT",
]


def get_setting(name: str) -> str | None:
    """Get a configuration value from environment variables or Streamlit secrets."""
    value = os.getenv(name)
    if value:
        return value

    try:
        value = st.secrets.get(name)
    except (FileNotFoundError, RuntimeError):
        value = None

    return str(value) if value else None


def get_missing_configuration() -> list[str]:
    """Return required application configuration variables that are not set."""
    return [name for name in REQUIRED_VARIABLES if not get_setting(name)]


def get_databricks_credentials() -> dict[str, str]:
    """Return shared Databricks workspace and service-principal credentials."""
    missing = [name for name in CONNECTION_VARIABLES if not get_setting(name)]
    if missing:
        raise RuntimeError(
            f"Missing Databricks connection configuration: {', '.join(missing)}"
        )

    return {
        "host": get_setting("DATABRICKS_HOST"),
        "http_path": get_setting("DATABRICKS_HTTP_PATH"),
        "client_id": get_setting("DATABRICKS_CLIENT_ID"),
        "client_secret": get_setting("DATABRICKS_CLIENT_SECRET"),
    }


def get_connection():
    """Create an authenticated Databricks SQL connection."""
    credentials = get_databricks_credentials()

    server_hostname = urlparse(credentials["host"]).netloc

    def credential_provider():
        config = Config(
            host=credentials["host"],
            client_id=credentials["client_id"],
            client_secret=credentials["client_secret"],
            scopes="sql:restricted-query",
        )
        return oauth_service_principal(config)

    return sql.connect(
        server_hostname=server_hostname,
        http_path=credentials["http_path"],
        credentials_provider=credential_provider,
    )
