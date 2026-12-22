import pandas as pd
import plotly.graph_objects as go
from connection import get_missing_configuration
from data import TABLE_NAME, load_gold_data
from databricks.sql.exc import Error as DatabricksSqlError

import streamlit as st

st.title("Provider Comparison")
st.caption("Compare Yahoo Finance market bars with Alpaca IEX observations.")
st.caption(f"Databricks Gold source: `{TABLE_NAME}`")

# Validate configuration
missing_variables = get_missing_configuration()

if missing_variables:
    st.error("Missing Databricks configuration. Check streamlit/.env.")
    st.code("\n".join(missing_variables))
    st.stop()

# Load Gold data
try:
    with st.spinner("Loading provider data from Databricks..."):
        _, df = load_gold_data()

except (DatabricksSqlError, KeyError, OSError, ValueError) as exc:
    st.error("Unable to connect to Databricks or query the Gold table.")
    st.exception(exc)
    st.stop()

if df.empty:
    st.warning("The Gold table returned no rows.")
    st.stop()

# Validate expected columns
required_columns = {
    "provider",
    "symbol",
    "bar_interval",
    "bar_timestamp_utc",
    "local_timestamp",
    "trading_session",
    "close",
    "volume",
}

missing_columns = required_columns.difference(df.columns)

if missing_columns:
    st.error(
        "The Gold query is missing required columns: "
        f"{', '.join(sorted(missing_columns))}"
    )
    st.stop()

# Normalize timestamps
df["bar_timestamp_utc"] = pd.to_datetime(
    df["bar_timestamp_utc"],
    utc=True,
)

# Provider availability
available_providers = set(df["provider"].dropna().unique())

if not {"yahoo", "alpaca"}.issubset(available_providers):
    st.error("The Gold data must contain both Yahoo and Alpaca observations.")
    st.stop()

# Filters
st.subheader("Comparison filters")

filter_col1, filter_col2, filter_col3 = st.columns(3)

symbols = sorted(df["symbol"].dropna().unique())
intervals = sorted(df["bar_interval"].dropna().unique())

sessions = sorted(df["trading_session"].dropna().unique())
session_options = ["All sessions", *sessions]

with filter_col1:
    selected_symbol = st.selectbox("Symbol", symbols)

with filter_col2:
    selected_interval = st.selectbox("Bar interval", intervals)

with filter_col3:
    default_session = sessions.index("regular") + 1 if "regular" in sessions else 0

    selected_session = st.selectbox(
        "Trading session",
        session_options,
        index=default_session,
    )

# Filter selected symbol and interval
filtered = df[
    (df["symbol"] == selected_symbol) & (df["bar_interval"] == selected_interval)
].copy()

if selected_session != "All sessions":
    filtered = filtered[filtered["trading_session"] == selected_session]

# Prepare provider-specific observations
comparison_columns = [
    "bar_timestamp_utc",
    "local_timestamp",
    "close",
    "volume",
]

yahoo = filtered[filtered["provider"] == "yahoo"][comparison_columns].rename(
    columns={
        "local_timestamp": "local_timestamp_yahoo",
        "close": "yahoo_close",
        "volume": "yahoo_volume",
    }
)

alpaca = filtered[filtered["provider"] == "alpaca"][comparison_columns].rename(
    columns={
        "local_timestamp": "local_timestamp_alpaca",
        "close": "alpaca_close",
        "volume": "alpaca_volume",
    }
)

# Match observations on the canonical UTC timestamp
comparison = yahoo.merge(
    alpaca,
    on="bar_timestamp_utc",
    how="outer",
    indicator=True,
    validate="one_to_one",
)

matched = comparison[comparison["_merge"] == "both"].copy()

yahoo_only = comparison[comparison["_merge"] == "left_only"].copy()

alpaca_only = comparison[comparison["_merge"] == "right_only"].copy()

st.divider()

# Coverage metrics
total_timestamps = len(comparison)
matched_count = len(matched)
yahoo_only_count = len(yahoo_only)
alpaca_only_count = len(alpaca_only)

match_rate = matched_count / total_timestamps * 100 if total_timestamps else 0

metric_col1, metric_col2, metric_col3, metric_col4 = st.columns(4)

metric_col1.metric("Matched bars", f"{matched_count:,}")
metric_col2.metric("Match rate", f"{match_rate:.1f}%")
metric_col3.metric("Yahoo-only bars", f"{yahoo_only_count:,}")
metric_col4.metric("Alpaca-only bars", f"{alpaca_only_count:,}")

if matched.empty:
    st.warning("No matching timestamps were found for the selected filters.")
    st.stop()

# Calculate percentage differences relative to Yahoo
matched["close_difference_pct"] = (
    (matched["alpaca_close"] - matched["yahoo_close"])
    / matched["yahoo_close"].where(matched["yahoo_close"] != 0)
) * 100

matched["volume_difference_pct"] = (
    (matched["alpaca_volume"] - matched["yahoo_volume"])
    / matched["yahoo_volume"].where(matched["yahoo_volume"] != 0)
) * 100

# Use Yahoo's local timestamp, falling back to Alpaca's
matched["chart_timestamp"] = pd.to_datetime(
    matched["local_timestamp_yahoo"]
).combine_first(pd.to_datetime(matched["local_timestamp_alpaca"]))

matched = matched.sort_values("bar_timestamp_utc")

# Calculate close-to-close returns across matched observations.
# This isolates price movement from differences in absolute price levels.
matched["yahoo_return_pct"] = matched["yahoo_close"].pct_change() * 100

matched["alpaca_return_pct"] = matched["alpaca_close"].pct_change() * 100

# Calculate percentage difference between provider returns.
# Yahoo is the reference, consistent with the price comparison.
matched["return_difference_pct"] = (
    (matched["alpaca_return_pct"] - matched["yahoo_return_pct"])
    / matched["yahoo_return_pct"].where(matched["yahoo_return_pct"] != 0)
) * 100

# Calculate the difference between provider returns in percentage points.
matched["return_spread_pp"] = matched["alpaca_return_pct"] - matched["yahoo_return_pct"]

# Comparison summary
st.subheader(f"{selected_symbol} provider agreement")

price_differences = matched["close_difference_pct"].dropna()

mean_absolute_price_difference = price_differences.abs().mean()
max_absolute_price_difference = price_differences.abs().max()

# Correlation of close-to-close percentage returns
matched_returns = matched[["yahoo_return_pct", "alpaca_return_pct"]].dropna()

return_correlation = (
    matched_returns["yahoo_return_pct"].corr(matched_returns["alpaca_return_pct"])
    if len(matched_returns) >= 2
    else float("nan")
)

# Directional price difference
near_zero_threshold = 0.01

above_yahoo = (price_differences > near_zero_threshold).sum()
below_yahoo = (price_differences < -near_zero_threshold).sum()
approximately_equal = (price_differences.abs() <= near_zero_threshold).sum()

total_price_observations = len(price_differences)

# Shared analysis tabs
overview_tab, price_tab, returns_tab, data_tab = st.tabs(
    [
        "Overview",
        "Price Differences",
        "Returns Analysis",
        "Data",
    ]
)


# ---------------------------------------------------------------------
# Overview
# ---------------------------------------------------------------------
with overview_tab:
    st.subheader("Provider agreement")

    summary_col1, summary_col2, summary_col3, summary_col4 = st.columns(4)

    summary_col1.metric(
        "Average absolute price difference",
        f"{mean_absolute_price_difference:.4f}%",
    )

    summary_col2.metric(
        "Maximum absolute price difference",
        f"{max_absolute_price_difference:.4f}%",
    )

    summary_col3.metric(
        "Price movement correlation",
        f"{return_correlation:.4f}" if pd.notna(return_correlation) else "N/A",
    )

    summary_col4.metric(
        "Matched observations",
        f"{matched_count:,}",
    )

    st.caption(
        "Price differences use Yahoo as the reference: "
        "(Alpaca - Yahoo) / Yahoo × 100. "
        "Return correlation measures the relationship between "
        "consecutive matched observations' percentage price changes."
    )

    st.divider()

    st.subheader("Directional price comparison")

    direction_col1, direction_col2, direction_col3 = st.columns(3)

    direction_col1.metric(
        "Alpaca above Yahoo",
        f"{above_yahoo / total_price_observations * 100:.1f}%"
        if total_price_observations
        else "N/A",
    )

    direction_col2.metric(
        "Alpaca below Yahoo",
        f"{below_yahoo / total_price_observations * 100:.1f}%"
        if total_price_observations
        else "N/A",
    )

    direction_col3.metric(
        "Approximately equal",
        f"{approximately_equal / total_price_observations * 100:.1f}%"
        if total_price_observations
        else "N/A",
    )

    st.caption("Differences within ±0.01% are classified as approximately equal.")

    st.divider()

    st.subheader("Provider closing prices")

    price_fig = go.Figure()

    price_fig.add_trace(
        go.Scatter(
            x=matched["chart_timestamp"],
            y=matched["yahoo_close"],
            name="Yahoo",
            mode="lines",
        )
    )

    price_fig.add_trace(
        go.Scatter(
            x=matched["chart_timestamp"],
            y=matched["alpaca_close"],
            name="Alpaca IEX",
            mode="lines",
        )
    )

    price_fig.update_layout(
        height=400,
        hovermode="x unified",
        yaxis_title="Closing price ($)",
        xaxis_title="Market Time (Eastern)",
        margin={"l": 20, "r": 20, "t": 30, "b": 20},
    )

    price_fig.update_xaxes(tickformat="%I:%M %p")

    st.plotly_chart(price_fig, use_container_width=True)


# ---------------------------------------------------------------------
# Price Differences
# ---------------------------------------------------------------------
with price_tab:
    st.subheader("Alpaca IEX vs. Yahoo — Price Difference")

    st.caption(
        "Percentage difference in closing prices at matching timestamps. "
        "Yahoo Finance is the reference."
    )

    price_difference_fig = go.Figure()

    price_difference_fig.add_trace(
        go.Scatter(
            x=matched["chart_timestamp"],
            y=matched["close_difference_pct"],
            name="Price difference",
            mode="lines",
            line={"width": 2},
            hovertemplate=("Time: %{x}<br>Price difference: %{y:.4f}%<extra></extra>"),
        )
    )

    price_difference_fig.add_hline(
        y=0,
        line_dash="dash",
        line_color="gray",
        opacity=0.7,
    )

    price_difference_fig.update_layout(
        height=400,
        hovermode="x unified",
        showlegend=False,
        margin={"l": 20, "r": 20, "t": 30, "b": 20},
        yaxis_title="Price difference (%)",
        xaxis_title="Market Time (Eastern)",
    )

    price_difference_fig.update_xaxes(tickformat="%I:%M %p")

    st.plotly_chart(
        price_difference_fig,
        use_container_width=True,
    )

    st.divider()

    st.subheader("Distribution of price differences")

    st.caption(
        "Frequency distribution of Alpaca's closing price differences "
        "relative to Yahoo Finance. The dashed line represents zero difference."
    )

    distribution_fig = go.Figure()

    distribution_fig.add_trace(
        go.Histogram(
            x=price_differences,
            nbinsx=40,
            name="Price difference",
            hovertemplate=(
                "Price difference: %{x:.4f}%<br>Observations: %{y}<extra></extra>"
            ),
        )
    )

    distribution_fig.add_vline(
        x=0,
        line_dash="dash",
        line_color="gray",
        opacity=0.8,
    )

    distribution_fig.update_layout(
        height=350,
        showlegend=False,
        xaxis_title="Alpaca price difference relative to Yahoo (%)",
        yaxis_title="Number of observations",
        margin={"l": 20, "r": 20, "t": 30, "b": 20},
    )

    st.plotly_chart(
        distribution_fig,
        use_container_width=True,
    )


# ---------------------------------------------------------------------
# Returns Analysis
# ---------------------------------------------------------------------
with returns_tab:
    st.subheader("Provider percentage returns")

    st.caption("Bar-to-bar percentage changes in closing prices for each provider.")

    returns_col1, returns_col2 = st.columns(2)

    with returns_col1:
        st.markdown("**Alpaca IEX**")

        alpaca_returns_fig = go.Figure()

        alpaca_returns_fig.add_trace(
            go.Bar(
                x=matched["chart_timestamp"],
                y=matched["alpaca_return_pct"],
                name="Alpaca IEX",
                marker_color=[
                    "seagreen" if value >= 0 else "indianred"
                    for value in matched["alpaca_return_pct"].fillna(0)
                ],
                hovertemplate=("Time: %{x}<br>Alpaca return: %{y:.4f}%<extra></extra>"),
            )
        )

        alpaca_returns_fig.add_hline(
            y=0,
            line_dash="dash",
            line_color="gray",
        )

        alpaca_returns_fig.update_layout(
            height=300,
            showlegend=False,
            yaxis_title="Return (%)",
            xaxis_title="Market Time (Eastern)",
            margin={"l": 20, "r": 20, "t": 20, "b": 20},
        )

        alpaca_returns_fig.update_xaxes(tickformat="%I:%M %p")

        st.plotly_chart(
            alpaca_returns_fig,
            use_container_width=True,
        )

    with returns_col2:
        st.markdown("**Yahoo Finance**")

        yahoo_returns_fig = go.Figure()

        yahoo_returns_fig.add_trace(
            go.Bar(
                x=matched["chart_timestamp"],
                y=matched["yahoo_return_pct"],
                name="Yahoo Finance",
                marker_color=[
                    "seagreen" if value >= 0 else "indianred"
                    for value in matched["yahoo_return_pct"].fillna(0)
                ],
                hovertemplate=("Time: %{x}<br>Yahoo return: %{y:.4f}%<extra></extra>"),
            )
        )

        yahoo_returns_fig.add_hline(
            y=0,
            line_dash="dash",
            line_color="gray",
        )

        yahoo_returns_fig.update_layout(
            height=300,
            showlegend=False,
            yaxis_title="Return (%)",
            xaxis_title="Market Time (Eastern)",
            margin={"l": 20, "r": 20, "t": 20, "b": 20},
        )

        yahoo_returns_fig.update_xaxes(tickformat="%I:%M %p")

        st.plotly_chart(
            yahoo_returns_fig,
            use_container_width=True,
        )

    st.divider()

    st.subheader("Alpaca IEX vs. Yahoo — Return Difference")

    st.caption(
        "Relative percentage difference between bar-to-bar returns. "
        "Yahoo Finance is the reference. Values can become very large "
        "when Yahoo's return is close to zero."
    )

    return_difference_fig = go.Figure()

    return_difference_fig.add_trace(
        go.Bar(
            x=matched["chart_timestamp"],
            y=matched["return_difference_pct"],
            name="Return difference",
            marker_color=[
                "seagreen" if value >= 0 else "indianred"
                for value in matched["return_difference_pct"].fillna(0)
            ],
            hovertemplate=("Time: %{x}<br>Return difference: %{y:.2f}%<extra></extra>"),
        )
    )

    return_difference_fig.add_hline(
        y=0,
        line_dash="dash",
        line_color="gray",
    )

    return_difference_fig.update_layout(
        height=300,
        showlegend=False,
        yaxis_title="Return difference (%)",
        xaxis_title="Market Time (Eastern)",
        margin={"l": 20, "r": 20, "t": 30, "b": 20},
    )

    return_difference_fig.update_xaxes(tickformat="%I:%M %p")

    st.plotly_chart(
        return_difference_fig,
        use_container_width=True,
    )

    st.divider()

    st.subheader("Alpaca IEX vs. Yahoo — Return Spread")

    st.caption(
        "Difference between Alpaca and Yahoo percentage returns, "
        "expressed in percentage points. Positive values indicate "
        "a higher Alpaca return."
    )

    return_spread_fig = go.Figure()

    return_spread_fig.add_trace(
        go.Bar(
            x=matched["chart_timestamp"],
            y=matched["return_spread_pp"],
            marker_color=[
                "green" if value >= 0 else "red"
                for value in matched["return_spread_pp"].fillna(0)
            ],
            name="Return Spread",
        )
    )

    return_spread_fig.add_hline(
        y=0,
        line_dash="dash",
        line_color="gray",
    )

    return_spread_fig.update_layout(
        height=300,
        xaxis_title="Market Time (Eastern)",
        yaxis_title="Return Spread (percentage points)",
        showlegend=False,
        margin={"l": 20, "r": 20, "t": 20, "b": 20},
    )

    return_spread_fig.update_xaxes(
        tickformat="%H:%M",
        hoverformat="%Y-%m-%d %H:%M:%S",
    )

    st.plotly_chart(
        return_spread_fig,
        use_container_width=True,
    )

    st.divider()

    st.subheader("Distribution of Return Spreads")

    st.caption(
        "Frequency distribution of the difference between provider returns. "
        "The dashed line represents zero spread."
    )

    return_distribution_fig = go.Figure()

    return_distribution_fig.add_trace(
        go.Histogram(
            x=matched["return_spread_pp"].dropna(),
            nbinsx=50,
            name="Return Spread",
            hovertemplate=(
                "Return spread: %{x:.5f} pp<br>Observations: %{y}<extra></extra>"
            ),
        )
    )

    return_distribution_fig.add_vline(
        x=0,
        line_dash="dash",
        line_color="gray",
    )

    return_distribution_fig.update_layout(
        height=350,
        xaxis_title="Return Spread (percentage points)",
        yaxis_title="Number of observations",
        showlegend=False,
        bargap=0.05,
        margin={"l": 20, "r": 20, "t": 20, "b": 20},
    )

    st.plotly_chart(
        return_distribution_fig,
        use_container_width=True,
    )

    st.divider()

    st.subheader("Provider Returns Comparison")

    st.caption("Signed bar-to-bar returns and the differences between providers.")

    returns_table = matched[
        [
            "chart_timestamp",
            "alpaca_return_pct",
            "yahoo_return_pct",
            "return_difference_pct",
            "return_spread_pp",
        ]
    ].copy()

    returns_table = returns_table.rename(
        columns={
            "chart_timestamp": "Market Time",
            "alpaca_return_pct": "Alpaca Return (%)",
            "yahoo_return_pct": "Yahoo Return (%)",
            "return_difference_pct": "Return Difference (%)",
            "return_spread_pp": "Return Spread (percentage points)",
        }
    )

    returns_table = returns_table.sort_values(
        "Market Time",
        ascending=False,
    )

    st.dataframe(
        returns_table,
        use_container_width=True,
        hide_index=True,
        column_config={
            "Market Time": st.column_config.DatetimeColumn(
                "Market Time (Eastern)",
                format="hh:mm:ss A",
            ),
            "Alpaca Return (%)": st.column_config.NumberColumn(
                "Alpaca Return (%)",
                format="%.4f%%",
            ),
            "Yahoo Return (%)": st.column_config.NumberColumn(
                "Yahoo Return (%)",
                format="%.4f%%",
            ),
            "Return Difference (%)": st.column_config.NumberColumn(
                "Return Difference (%)",
                format="%.2f%%",
            ),
            "Return Spread (percentage points)": st.column_config.NumberColumn(
                "Return Spread (pp)",
                format="%.5f",
            ),
        },
    )


# ---------------------------------------------------------------------
# Data
# ---------------------------------------------------------------------
with data_tab:
    st.subheader("Unmatched provider observations")

    st.write(
        "These observations exist in one provider's data but have no "
        "matching UTC timestamp in the other provider."
    )

    unmatched_col1, unmatched_col2 = st.columns(2)

    with unmatched_col1:
        st.markdown("**Yahoo only**")
        st.dataframe(
            yahoo_only[
                [
                    "bar_timestamp_utc",
                    "yahoo_close",
                    "yahoo_volume",
                ]
            ].sort_values("bar_timestamp_utc"),
            use_container_width=True,
            hide_index=True,
        )

    with unmatched_col2:
        st.markdown("**Alpaca only**")
        st.dataframe(
            alpaca_only[
                [
                    "bar_timestamp_utc",
                    "alpaca_close",
                    "alpaca_volume",
                ]
            ].sort_values("bar_timestamp_utc"),
            use_container_width=True,
            hide_index=True,
        )

    st.divider()

    st.subheader("Matched provider observations")

    st.dataframe(
        matched[
            [
                "chart_timestamp",
                "yahoo_close",
                "alpaca_close",
                "close_difference_pct",
                "yahoo_volume",
                "alpaca_volume",
                "volume_difference_pct",
            ]
        ].sort_values("chart_timestamp", ascending=False),
        use_container_width=True,
        hide_index=True,
    )


st.caption(
    "Data is queried directly from Databricks Gold. "
    "UTC timestamps determine matching; local timestamps are used for display."
)
