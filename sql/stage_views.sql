CREATE VIEW IF NOT EXISTS v_stage_skew_summary AS
SELECT
    run_id,
    strategy_name,
    COUNT(*) AS partitions,
    SUM(row_count) AS total_rows,
    MAX(row_count) AS max_partition_rows,
    ROUND(AVG(total_task_sec), 2) AS mean_task_sec,
    ROUND(MAX(total_task_sec), 2) AS max_task_sec,
    ROUND(SUM(sink_wait_sec) / NULLIF(SUM(total_task_sec), 0.0), 4) AS sink_wait_fraction
FROM partition_telemetry
GROUP BY run_id, strategy_name;
