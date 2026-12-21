CREATE TEMPORARY VIEW run_context AS
SELECT
    :run_id AS ingestion_run_id,
    TIMESTAMP_MILLIS(
        CAST(:ingested_at_ms AS BIGINT)
    ) AS ingested_at_utc;
