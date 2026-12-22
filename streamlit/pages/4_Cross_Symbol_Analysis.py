import pandas as pd
import plotly.graph_objects as go
from connection import get_missing_configuration
from data import TABLE_NAME, load_gold_data
from databricks.sql.exc import Error as DatabricksSqlError

import streamlit as st

st.title("Cross-Symbol Analysis")
st.caption(
    "Identify patterns in Yahoo Finance and Alpaca IEX discrepancies "
    "across multiple symbols."
)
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

# ---------------------------------------------------------------------
# Filters
# ---------------------------------------------------------------------
st.subheader("Analysis filters")

symbols = sorted(df["symbol"].dropna().unique())
intervals = sorted(df["bar_interval"].dropna().unique())
sessions = sorted(df["trading_session"].dropna().unique())

filter_col1, filter_col2, filter_col3 = st.columns(3)

with filter_col1:
    selected_symbols = st.multiselect(
        "Symbols",
        options=symbols,
        default=symbols,
    )

with filter_col2:
    selected_interval = st.selectbox(
        "Bar interval",
        intervals,
    )

with filter_col3:
    default_session = sessions.index("regular") if "regular" in sessions else 0

    selected_session = st.selectbox(
        "Trading session",
        sessions,
        index=default_session,
    )

if not selected_symbols:
    st.info("Select at least one symbol to begin the analysis.")
    st.stop()

# Filter selected symbols, interval, and session
filtered = df[
    df["symbol"].isin(selected_symbols)
    & (df["bar_interval"] == selected_interval)
    & (df["trading_session"] == selected_session)
].copy()

if filtered.empty:
    st.warning("No observations were found for the selected filters.")
    st.stop()

# ---------------------------------------------------------------------
# Prepare provider-specific observations
# ---------------------------------------------------------------------
comparison_columns = [
    "symbol",
    "bar_timestamp_utc",
    "local_timestamp",
    "close",
]

yahoo = filtered[filtered["provider"] == "yahoo"][comparison_columns].rename(
    columns={
        "local_timestamp": "local_timestamp_yahoo",
        "close": "yahoo_close",
    }
)

alpaca = filtered[filtered["provider"] == "alpaca"][comparison_columns].rename(
    columns={
        "local_timestamp": "local_timestamp_alpaca",
        "close": "alpaca_close",
    }
)

# Match observations by symbol and canonical UTC timestamp
comparison = yahoo.merge(
    alpaca,
    on=["symbol", "bar_timestamp_utc"],
    how="outer",
    indicator=True,
    validate="one_to_one",
)

matched = comparison[comparison["_merge"] == "both"].copy()

if matched.empty:
    st.warning("No matching provider observations were found.")
    st.stop()

# ---------------------------------------------------------------------
# Calculate comparison metrics
# ---------------------------------------------------------------------
matched["close_difference_pct"] = (
    (matched["alpaca_close"] - matched["yahoo_close"])
    / matched["yahoo_close"].where(matched["yahoo_close"] != 0)
) * 100

matched["chart_timestamp"] = pd.to_datetime(
    matched["local_timestamp_yahoo"]
).combine_first(pd.to_datetime(matched["local_timestamp_alpaca"]))

matched = matched.sort_values(["symbol", "bar_timestamp_utc"])

# Calculate returns independently for each symbol
matched["yahoo_return_pct"] = (
    matched.groupby("symbol")["yahoo_close"].pct_change() * 100
)

matched["alpaca_return_pct"] = (
    matched.groupby("symbol")["alpaca_close"].pct_change() * 100
)

matched["return_spread_pp"] = matched["alpaca_return_pct"] - matched["yahoo_return_pct"]

# ---------------------------------------------------------------------
# Cross-symbol metrics
# ---------------------------------------------------------------------
summary_rows = []

for symbol, symbol_data in matched.groupby("symbol"):
    price_differences = symbol_data["close_difference_pct"].dropna()

    return_spreads = symbol_data["return_spread_pp"].dropna()

    returns = symbol_data[["yahoo_return_pct", "alpaca_return_pct"]].dropna()

    correlation = (
        returns["yahoo_return_pct"].corr(returns["alpaca_return_pct"])
        if len(returns) >= 2
        else float("nan")
    )

    summary_rows.append(
        {
            "Symbol": symbol,
            "Matched Bars": len(symbol_data),
            "Avg Abs Price Difference (%)": (price_differences.abs().mean()),
            "Max Abs Price Difference (%)": (price_differences.abs().max()),
            "Avg Abs Return Spread (pp)": (return_spreads.abs().mean()),
            "Max Abs Return Spread (pp)": (return_spreads.abs().max()),
            "Return Correlation": correlation,
            "Within ±0.01 pp (%)": (
                (return_spreads.abs() <= 0.01).mean() * 100
                if len(return_spreads)
                else float("nan")
            ),
        }
    )

summary = pd.DataFrame(summary_rows)


# ---------------------------------------------------------------------
# Cross-Symbol Comparison
# ---------------------------------------------------------------------
st.divider()
st.subheader("Cross-Symbol Comparison")

st.caption(
    "Compare average provider disagreement and return agreement "
    "across the selected symbols."
)

summary = summary.sort_values(
    "Avg Abs Return Spread (pp)",
    ascending=False,
)

# Keep the same symbol ordering for both disagreement charts
symbol_order = summary["Symbol"].tolist()

# ---------------------------------------------------------------------
# Average provider disagreement
# ---------------------------------------------------------------------
st.markdown("#### Average Provider Disagreement")

st.caption(
    "Average absolute differences between Yahoo and Alpaca. "
    "Price differences and return spreads use separate scales."
)

price_col, return_col = st.columns(2)

with price_col:
    price_fig = go.Figure(
        go.Bar(
            x=summary["Avg Abs Price Difference (%)"],
            y=summary["Symbol"],
            orientation="h",
            text=summary["Avg Abs Price Difference (%)"].map(
                lambda value: f"{value:.4f}%"
            ),
            textposition="outside",
            cliponaxis=False,
            marker_color="#3985C8",
            hovertemplate=(
                "Symbol: %{y}<br>"
                "Average absolute price difference: %{x:.5f}%"
                "<extra></extra>"
            ),
        )
    )

    price_fig.update_layout(
        height=max(350, len(summary) * 45),
        showlegend=False,
        xaxis_title="Average Absolute Price Difference (%)",
        yaxis_title=None,
        margin={"l": 10, "r": 65, "t": 20, "b": 50},
    )

    price_fig.update_yaxes(
        categoryorder="array",
        categoryarray=symbol_order,
        autorange="reversed",
    )

    st.plotly_chart(
        price_fig,
        use_container_width=True,
    )

with return_col:
    return_fig = go.Figure(
        go.Bar(
            x=summary["Avg Abs Return Spread (pp)"],
            y=summary["Symbol"],
            orientation="h",
            text=summary["Avg Abs Return Spread (pp)"].map(
                lambda value: f"{value:.4f}"
            ),
            textposition="outside",
            cliponaxis=False,
            marker_color="#D18A38",
            hovertemplate=(
                "Symbol: %{y}<br>"
                "Average absolute return spread: %{x:.5f} pp"
                "<extra></extra>"
            ),
        )
    )

    return_fig.update_layout(
        height=max(350, len(summary) * 45),
        showlegend=False,
        xaxis_title="Average Absolute Return Spread (pp)",
        yaxis_title=None,
        margin={"l": 10, "r": 65, "t": 20, "b": 50},
    )

    return_fig.update_yaxes(
        categoryorder="array",
        categoryarray=symbol_order,
        autorange="reversed",
    )

    st.plotly_chart(
        return_fig,
        use_container_width=True,
    )

# ---------------------------------------------------------------------
# Return agreement
# ---------------------------------------------------------------------
st.markdown("#### Return Agreement")

st.caption(
    "Percentage of matched bars where the absolute return spread "
    "is within ±0.01 percentage points. Lower values indicate "
    "less frequent close agreement."
)

agreement_summary = summary.sort_values(
    "Within ±0.01 pp (%)",
    ascending=True,
)

agreement_fig = go.Figure(
    go.Bar(
        x=agreement_summary["Within ±0.01 pp (%)"],
        y=agreement_summary["Symbol"],
        orientation="h",
        text=agreement_summary["Within ±0.01 pp (%)"].map(
            lambda value: f"{value:.1f}%"
        ),
        textposition="outside",
        cliponaxis=False,
        marker_color="#3985C8",
        hovertemplate=(
            "Symbol: %{y}<br>Bars within ±0.01 pp: %{x:.1f}%<extra></extra>"
        ),
    )
)

agreement_fig.update_layout(
    height=max(350, len(agreement_summary) * 45),
    showlegend=False,
    xaxis_title="Matched Bars Within ±0.01 pp (%)",
    yaxis_title=None,
    margin={"l": 10, "r": 65, "t": 20, "b": 50},
)

agreement_fig.update_yaxes(
    categoryorder="array",
    categoryarray=agreement_summary["Symbol"].tolist(),
    autorange="reversed",
)

agreement_fig.update_xaxes(
    range=[
        0,
        min(
            100,
            agreement_summary["Within ±0.01 pp (%)"].max() * 1.2,
        ),
    ],
)

st.plotly_chart(
    agreement_fig,
    use_container_width=True,
)

# ---------------------------------------------------------------------
# Detailed metrics
# ---------------------------------------------------------------------
with st.expander("View detailed comparison metrics"):
    st.dataframe(
        summary,
        use_container_width=True,
        hide_index=True,
        column_config={
            "Avg Abs Price Difference (%)": st.column_config.NumberColumn(
                format="%.5f%%",
            ),
            "Max Abs Price Difference (%)": st.column_config.NumberColumn(
                format="%.5f%%",
            ),
            "Avg Abs Return Spread (pp)": st.column_config.NumberColumn(
                format="%.5f",
            ),
            "Max Abs Return Spread (pp)": st.column_config.NumberColumn(
                format="%.5f",
            ),
            "Return Correlation": st.column_config.NumberColumn(
                format="%.4f",
            ),
            "Within ±0.01 pp (%)": st.column_config.NumberColumn(
                format="%.1f%%",
            ),
        },
    )


# ---------------------------------------------------------------------
# Return Spread by Symbol
# ---------------------------------------------------------------------
st.divider()
st.subheader("Return Spread by Symbol")

st.caption(
    "Distribution of percentage-point differences between Alpaca "
    "and Yahoo bar-to-bar returns. Points outside the boxes are "
    "potentially interesting observations."
)

box_fig = go.Figure()

for symbol in sorted(matched["symbol"].unique()):
    symbol_spreads = matched.loc[
        matched["symbol"] == symbol,
        "return_spread_pp",
    ].dropna()

    box_fig.add_trace(
        go.Box(
            y=symbol_spreads,
            name=symbol,
            boxpoints="outliers",
            hovertemplate=(
                "Symbol: " + symbol + "<br>Return spread: %{y:.5f} pp<extra></extra>"
            ),
        )
    )

box_fig.add_hline(
    y=0,
    line_dash="dash",
    line_color="gray",
)

box_fig.update_layout(
    height=500,
    showlegend=False,
    xaxis_title="Symbol",
    yaxis_title="Return Spread (percentage points)",
    boxmode="group",
    margin={"l": 20, "r": 20, "t": 30, "b": 20},
)

st.plotly_chart(
    box_fig,
    use_container_width=True,
)

# ---------------------------------------------------------------------
# Cross-Symbol Return Spread Heatmap
# ---------------------------------------------------------------------
st.divider()
st.subheader("Cross-Symbol Return Spread Heatmap")

st.caption(
    "Each cell represents the difference between Alpaca and Yahoo "
    "bar-to-bar returns for a symbol at a matching timestamp. "
    "Positive values indicate a higher Alpaca return."
)

heatmap_data = matched.pivot(
    index="symbol",
    columns="chart_timestamp",
    values="return_spread_pp",
)

heatmap_data = heatmap_data.sort_index()

heatmap_fig = go.Figure(
    data=go.Heatmap(
        z=heatmap_data.values,
        x=heatmap_data.columns,
        y=heatmap_data.index,
        colorscale="RdBu",
        zmid=0,
        colorbar={
            "title": "Spread (pp)",
        },
        hovertemplate=(
            "Symbol: %{y}<br>Time: %{x}<br>Return spread: %{z:.5f} pp<extra></extra>"
        ),
    )
)

heatmap_fig.update_layout(
    height=max(400, len(heatmap_data.index) * 45),
    xaxis_title="Market Time (Eastern)",
    yaxis_title="Symbol",
    margin={"l": 20, "r": 20, "t": 30, "b": 20},
)

heatmap_fig.update_xaxes(
    tickformat="%H:%M",
)

st.plotly_chart(
    heatmap_fig,
    use_container_width=True,
)

st.caption(
    "Data is queried directly from Databricks Gold. "
    "UTC timestamps determine matching; local timestamps are used for display."
)
