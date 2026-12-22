import streamlit as st

st.set_page_config(
    page_title="Market Data Comparison",
    page_icon="📈",
    layout="wide",
)

st.title("Market Data Comparison")
st.write(
    """
    Explore market bars from multiple providers and compare their
    observations using analytical data products built in Databricks.
    """
)

st.info(
    "Use the navigation menu to open the Connection Status page. "
    "We'll validate the shared Databricks connection and data modules "
    "there before building the dashboards."
)
