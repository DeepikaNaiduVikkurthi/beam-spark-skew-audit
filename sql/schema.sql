CREATE TABLE IF NOT EXISTS skew_audit_runs (
    run_id TEXT PRIMARY KEY,
    seed INTEGER NOT NULL,
    daily_records INTEGER NOT NULL,
    num_partitions INTEGER NOT NULL,
    base_workers INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS partition_telemetry (
    run_id TEXT NOT NULL,
    strategy_name TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    row_count INTEGER NOT NULL,
    compute_sec REAL NOT NULL,
    shuffle_sec REAL NOT NULL,
    sink_wait_sec REAL NOT NULL,
    total_task_sec REAL NOT NULL,
    PRIMARY KEY (run_id, strategy_name, partition_id)
);
