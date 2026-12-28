import os
from pathlib import Path
from urllib.parse import urlparse

from databricks import sql
from databricks.sdk.core import Config, oauth_service_principal
from dotenv import load_dotenv

APP_DIR = Path(__file__).resolve().parent
load_dotenv(APP_DIR / ".env")

REQUIRED_VARIABLES = [
    "DATABRICKS_HOST",
    "DATABRICKS_HTTP_PATH",
    "DATABRICKS_CLIENT_ID",
    "DATABRICKS_CLIENT_SECRET",
]


def get_missing_configuration() -> list[str]:
    """Return required Databricks environment variables that are not set."""
    return [variable for variable in REQUIRED_VARIABLES if not os.getenv(variable)]


def get_databricks_credentials() -> dict[str, str]:
    """Return shared Databricks workspace and service-principal credentials."""
    return {
        "host": os.environ["DATABRICKS_HOST"],
        "client_id": os.environ["DATABRICKS_CLIENT_ID"],
        "client_secret": os.environ["DATABRICKS_CLIENT_SECRET"],
    }


def get_connection():
    """Create an authenticated Databricks SQL connection."""
    credentials = get_databricks_credentials()

    server_hostname = urlparse(credentials["host"]).netloc
    http_path = os.environ["DATABRICKS_HTTP_PATH"]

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
        http_path=http_path,
        credentials_provider=credential_provider,
    )
