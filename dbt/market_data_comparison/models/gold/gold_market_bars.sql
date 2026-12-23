SELECT
    -- Provider and bar identity
    provider,
    symbol,
    bar_interval,
    bar_timestamp_utc,

    -- Trading context
    trading_date,
    trading_session,
    local_timestamp,

    -- Market data
    open,
    high,
    low,
    close,
    volume,

    -- Provider-specific market attributes
    trade_count,
    vwap,
    adj_close,
    dividends,
    stock_splits,
    provider_feed,
    adjustment

FROM {{ source('market_data', 'silver_market_bars') }}

WHERE __END_AT IS NULL
