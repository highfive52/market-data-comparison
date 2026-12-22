import pandas as pd
import plotly.graph_objects as go
from connection import get_missing_configuration
from data import TABLE_NAME, load_gold_data
from databricks.sql.exc import Error as DatabricksSqlError
from plotly.subplots import make_subplots

import streamlit as st


def render_provider_chart(
    df: pd.DataFrame,
    provider: str,
    chart_title: str,
) -> None:
    """Render a provider's candlestick and volume charts."""

    provider_df = df[
        df["provider"]
        .str.lower()
        .isin({"yahoo": ["yahoo", "yfinance"], "alpaca": ["alpaca"]}[provider])
    ].copy()

    st.subheader(chart_title)

    if provider_df.empty:
        st.info(f"No {provider.title()} bars are available for this selection.")
        return

    provider_df["bar_timestamp_utc"] = pd.to_datetime(
        provider_df["bar_timestamp_utc"],
        utc=True,
        errors="coerce",
    )

    provider_df = provider_df.dropna(
        subset=[
            "bar_timestamp_utc",
            "open",
            "high",
            "low",
            "close",
        ]
    ).sort_values("bar_timestamp_utc")

    if provider_df.empty:
        st.info("No valid OHLC records are available for this selection.")
        return

    # Green volume bars for upward candles; red for downward candles.
    volume_colors = [
        "#26a69a" if close >= open_ else "#ef5350"
        for open_, close in zip(
            provider_df["open"],
            provider_df["close"],
        )
    ]

    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.04,
        row_heights=[0.75, 0.25],
        subplot_titles=("Price", "Volume"),
    )

    # Candlestick price chart
    fig.add_trace(
        go.Candlestick(
            x=provider_df["local_timestamp"],
            open=provider_df["open"],
            high=provider_df["high"],
            low=provider_df["low"],
            close=provider_df["close"],
            increasing_line_color="#26a69a",
            decreasing_line_color="#ef5350",
            name="Price",
        ),
        row=1,
        col=1,
    )

    # Volume chart
    fig.add_trace(
        go.Bar(
            x=provider_df["local_timestamp"],
            y=provider_df["volume"],
            marker_color=volume_colors,
            name="Volume",
        ),
        row=2,
        col=1,
    )

    fig.update_layout(
        height=650,
        template="plotly_white",
        showlegend=False,
        hovermode="x unified",
        margin={"l": 20, "r": 20, "t": 60, "b": 20},
        xaxis_rangeslider_visible=False,
    )

    fig.update_yaxes(title_text="Price", row=1, col=1)
    fig.update_yaxes(title_text="Volume", row=2, col=1)
    fig.update_xaxes(
        title_text="Market Time (Eastern)",
        tickformat="%I:%M %p",
        row=2,
        col=1,
    )

    st.plotly_chart(fig, use_container_width=True)

    st.caption(
        f"{len(provider_df):,} {provider.title()} bars | "
        f"Latest bar: {provider_df['local_timestamp'].max()}"
    )


st.title("Market Data Explorer")
st.caption(f"Databricks Gold source: `{TABLE_NAME}`")

# Validate configuration
missing_variables = get_missing_configuration()

if missing_variables:
    st.error("Missing Databricks configuration. Check streamlit/.env.")
    st.code("\n".join(missing_variables))
    st.stop()

# Load Gold data
try:
    with st.spinner("Loading market data from Databricks..."):
        _, df = load_gold_data()

except (DatabricksSqlError, KeyError, OSError, ValueError) as exc:
    st.error("Unable to connect to Databricks or query the Gold table.")
    st.exception(exc)
    st.stop()

if df.empty:
    st.warning("The Gold table returned no rows.")
    st.stop()

# Filters
st.subheader("Market data filters")

filter_col1, filter_col2 = st.columns(2)

symbols = sorted(df["symbol"].dropna().unique())
intervals = sorted(df["bar_interval"].dropna().unique())

with filter_col1:
    selected_symbol = st.selectbox("Symbol", symbols)

with filter_col2:
    selected_interval = st.selectbox("Bar interval", intervals)

# Apply filters
filtered = df[
    (df["symbol"] == selected_symbol) & (df["bar_interval"] == selected_interval)
].copy()

st.divider()

if filtered.empty:
    st.info("No market data matches the selected filters.")
    st.stop()

st.subheader(f"{selected_symbol} | {selected_interval} bars")

# Yahoo Finance chart
render_provider_chart(
    filtered,
    provider="yahoo",
    chart_title="Yahoo Finance",
)

st.divider()

# Alpaca chart
render_provider_chart(
    filtered,
    provider="alpaca",
    chart_title="Alpaca",
)

st.caption(
    "Data is queried directly from Databricks Gold. "
    "This application does not maintain a separate local copy of market data."
)
