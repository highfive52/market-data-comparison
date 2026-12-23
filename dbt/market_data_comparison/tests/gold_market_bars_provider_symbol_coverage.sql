WITH silver_current AS (
    SELECT DISTINCT
        provider,
        symbol
    FROM {{ source('market_data', 'silver_market_bars') }}
    WHERE __END_AT IS NULL
),

gold AS (
    SELECT DISTINCT
        provider,
        symbol
    FROM {{ ref('gold_market_bars') }}
),

missing_from_gold AS (
    SELECT
        'missing_from_gold' AS issue,
        silver.provider,
        silver.symbol
    FROM silver_current silver
    LEFT ANTI JOIN gold
        ON silver.provider = gold.provider
       AND silver.symbol = gold.symbol
),

missing_from_silver AS (
    SELECT
        'missing_from_silver' AS issue,
        gold.provider,
        gold.symbol
    FROM gold
    LEFT ANTI JOIN silver_current silver
        ON gold.provider = silver.provider
       AND gold.symbol = silver.symbol
)

SELECT * FROM missing_from_gold

UNION ALL

SELECT * FROM missing_from_silver
