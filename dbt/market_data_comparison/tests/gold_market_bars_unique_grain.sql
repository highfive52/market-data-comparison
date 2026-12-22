SELECT
    provider,
    symbol,
    bar_interval,
    bar_timestamp_utc,
    COUNT(*) AS row_count

FROM {{ ref('gold_market_bars') }}

GROUP BY
    provider,
    symbol,
    bar_interval,
    bar_timestamp_utc

HAVING COUNT(*) > 1
