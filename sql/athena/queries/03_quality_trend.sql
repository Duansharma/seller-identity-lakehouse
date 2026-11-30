-- Data quality over time, one row per pipeline run, newest first.
-- A rising quarantine rate usually means an upstream system changed.
SELECT
    run_at,
    status,
    row_counts.bronze_rows,
    row_counts.silver_rows,
    row_counts.quarantined_rows,
    ROUND(CAST(row_counts.quarantined_rows AS double) / row_counts.after_dedup_rows, 4) AS quarantine_rate
FROM seller_identity.quality_runs
ORDER BY run_at DESC
LIMIT 30;
