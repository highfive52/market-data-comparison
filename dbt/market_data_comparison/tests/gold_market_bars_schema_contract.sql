{% set gold_relation = ref('gold_market_bars') %}

WITH expected_columns AS (
    SELECT column_name
    FROM VALUES
        ('provider'),
        ('symbol'),
        ('bar_interval'),
        ('bar_timestamp_utc'),
        ('trading_date'),
        ('trading_session'),
        ('local_timestamp'),
        ('open'),
        ('high'),
        ('low'),
        ('close'),
        ('volume'),
        ('trade_count'),
        ('vwap'),
        ('adj_close'),
        ('dividends'),
        ('stock_splits'),
        ('provider_feed'),
        ('adjustment')
    AS expected(column_name)
),

actual_columns AS (
    SELECT LOWER(column_name) AS column_name
    FROM {{ gold_relation.database }}.information_schema.columns
    WHERE table_schema = '{{ gold_relation.schema }}'
      AND table_name = '{{ gold_relation.identifier }}'
),

missing_columns AS (
    SELECT
        'missing' AS issue,
        expected.column_name
    FROM expected_columns expected
    LEFT ANTI JOIN actual_columns actual
        ON expected.column_name = actual.column_name
),

unexpected_columns AS (
    SELECT
        'unexpected' AS issue,
        actual.column_name
    FROM actual_columns actual
    LEFT ANTI JOIN expected_columns expected
        ON actual.column_name = expected.column_name
)

SELECT * FROM missing_columns

UNION ALL

SELECT * FROM unexpected_columns
