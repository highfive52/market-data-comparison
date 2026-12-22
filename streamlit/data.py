import pandas as pd
from connection import get_connection

import streamlit as st

TABLE_NAME = "mdc_dev.gold.gold_market_bars"


@st.cache_data(ttl=60)
def load_gold_data() -> tuple[int, pd.DataFrame]:
    """Load the Gold row count and a sample of market bar records."""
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
                local_timestamp,
                trading_date,
                trading_session,
                open,
                high,
                low,
                close,
                volume
            FROM {TABLE_NAME}
            WHERE trading_session = 'regular'
            ORDER BY bar_timestamp_utc DESC
            LIMIT 10000
            """
        )

        rows = cursor.fetchall()
        columns = [column[0] for column in cursor.description]

    return total_rows, pd.DataFrame(rows, columns=columns)
