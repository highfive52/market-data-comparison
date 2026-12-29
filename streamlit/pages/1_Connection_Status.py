from connection import get_missing_configuration
from data import TABLE_NAME, load_gold_data
from databricks.sql.exc import Error as DatabricksSqlError

import streamlit as st

st.title("Connection Status")
st.caption(f"Databricks Gold source: `{TABLE_NAME}`")

missing_variables = get_missing_configuration()

if missing_variables:
    st.error("Missing required application configuration.")
    st.caption(
        "Configure these values in streamlit/.env for local development "
        "or in Streamlit Community Cloud app secrets for deployment."
    )
    st.code("\n".join(missing_variables))
    st.stop()

try:
    with st.spinner("Connecting to Databricks and querying Gold..."):
        total_rows, df = load_gold_data()

except (DatabricksSqlError, KeyError, OSError, ValueError, RuntimeError) as exc:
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

st.dataframe(
    provider_counts,
    use_container_width=True,
    hide_index=True,
)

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
        filtered.sort_values(
            "bar_timestamp_utc",
            ascending=False,
        ),
        use_container_width=True,
        hide_index=True,
    )

st.caption(
    "Data is queried directly from Databricks. "
    "This application does not maintain a separate local copy of Gold."
)
