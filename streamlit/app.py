import os
from pathlib import Path
from urllib.parse import urlparse

import pandas as pd
from databricks import sql
from databricks.sdk.core import Config, oauth_service_principal
from databricks.sql.exc import Error as DatabricksSqlError
from dotenv import load_dotenv

import streamlit as st

APP_DIR = Path(__file__).resolve().parent
load_dotenv(APP_DIR / ".env")

TABLE_NAME = "mdc_dev.gold.gold_market_bars"


def get_connection():
    host = os.environ["DATABRICKS_HOST"]
    server_hostname = urlparse(host).netloc

    client_id = os.environ["DATABRICKS_CLIENT_ID"]
    client_secret = os.environ["DATABRICKS_CLIENT_SECRET"]
    http_path = os.environ["DATABRICKS_HTTP_PATH"]

    def credential_provider():
        config = Config(
            host=host,
            client_id=client_id,
            client_secret=client_secret,
            scopes="sql:restricted-query",
        )
        return oauth_service_principal(config)

    return sql.connect(
        server_hostname=server_hostname,
        http_path=http_path,
        credentials_provider=credential_provider,
    )


@st.cache_data(ttl=60)
def load_gold_data():
    with get_connection() as connection, connection.cursor() as cursor:
        cursor.execute(
            f"""
                SELECT COUNT(*) AS total_rows
                FROM {TABLE_NAME}
                """
        )
        total_rows = cursor.fetchone()[0]

        cursor.execute(
            f"""
                SELECT
                    provider,
                    symbol,
                    bar_interval,
                    bar_timestamp_utc,
                    open,
                    high,
                    low,
                    close,
                    volume
                FROM {TABLE_NAME}
                ORDER BY bar_timestamp_utc DESC
                LIMIT 10000
                """
        )

        rows = cursor.fetchall()
        columns = [column[0] for column in cursor.description]

    return total_rows, pd.DataFrame(rows, columns=columns)


st.set_page_config(
    page_title="Market Data Connectivity Test",
    page_icon="📈",
    layout="wide",
)

st.title("Market Data Connectivity Test")
st.caption(f"Databricks Gold source: `{TABLE_NAME}`")

required_variables = [
    "DATABRICKS_HOST",
    "DATABRICKS_HTTP_PATH",
    "DATABRICKS_CLIENT_ID",
    "DATABRICKS_CLIENT_SECRET",
]

if not all(os.getenv(key) for key in required_variables):
    st.error("Missing Databricks configuration. Check streamlit/.env.")
    st.stop()

try:
    with st.spinner("Connecting to Databricks and querying Gold..."):
        total_rows, df = load_gold_data()

except (DatabricksSqlError, KeyError, OSError, ValueError) as exc:
    st.error("Unable to connect to Databricks or query the Gold table.")
    st.exception(exc)
    st.stop()

if df.empty:
    st.warning("The Gold table returned no rows.")
    st.stop()

st.success(
    "Successfully connected to Databricks using the Streamlit service principal."
)

# Overview metrics
col1, col2, col3 = st.columns(3)

col1.metric("Gold table rows", f"{total_rows:,}")
col2.metric("Providers", df["provider"].nunique())
col3.metric("Symbols", df["symbol"].nunique())

st.divider()

# Provider coverage
st.subheader("Provider coverage")

provider_counts = df.groupby("provider").size().reset_index(name="rows")

st.dataframe(provider_counts, use_container_width=True, hide_index=True)

# Market data explorer
st.subheader("Market data explorer")

symbols = sorted(df["symbol"].dropna().unique())
selected_symbol = st.selectbox("Select symbol", symbols)

providers = sorted(df["provider"].dropna().unique())
selected_providers = st.multiselect(
    "Providers",
    providers,
    default=providers,
)

filtered = df[
    (df["symbol"] == selected_symbol) & (df["provider"].isin(selected_providers))
].copy()

filtered = filtered.sort_values("bar_timestamp_utc")

if filtered.empty:
    st.info("No rows match the selected filters.")
else:
    st.markdown("**Closing price**")
    st.line_chart(
        filtered,
        x="bar_timestamp_utc",
        y="close",
        color="provider",
    )

    st.markdown("**Volume**")
    st.bar_chart(
        filtered,
        x="bar_timestamp_utc",
        y="volume",
        color="provider",
    )

    st.markdown("**Returned Gold records**")
    st.dataframe(
        filtered.sort_values("bar_timestamp_utc", ascending=False),
        use_container_width=True,
        hide_index=True,
    )

st.caption(
    "Data is queried directly from Databricks. "
    "This application does not maintain a separate local copy of Gold."
)
