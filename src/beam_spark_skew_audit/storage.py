"""SQLite telemetry ledger and analytical view queries for Spark/Beam stage audits."""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

from beam_spark_skew_audit.auditor import STRATEGY_NAMES, SkewAuditReport

SQL_DIR = Path(__file__).resolve().parents[2] / "sql"


def persist_skew_report(
    report: SkewAuditReport,
    db_path: str | Path,
    *,
    run_id: str = "skew-audit-run",
) -> Path:
    """Persist per-partition telemetry and create v_stage_skew_summary view."""
    target = Path(db_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(target))
    try:
        conn.executescript((SQL_DIR / "schema.sql").read_text(encoding="utf-8"))
        conn.executescript((SQL_DIR / "stage_views.sql").read_text(encoding="utf-8"))

        conn.execute("DELETE FROM partition_telemetry WHERE run_id = ?", (run_id,))
        conn.execute("DELETE FROM skew_audit_runs WHERE run_id = ?", (run_id,))

        p = report.policy.pipeline
        conn.execute(
            """
            INSERT INTO skew_audit_runs
                (run_id, seed, daily_records, num_partitions, base_workers)
            VALUES (?, ?, ?, ?, ?)
            """,
            (run_id, report.policy.seed, p.daily_records, p.num_partitions, p.base_workers),
        )

        rows = []
        for strategy in STRATEGY_NAMES:
            ex = report.executions[strategy]
            for task in ex.tasks:
                rows.append(
                    (
                        run_id,
                        strategy,
                        task.partition_id,
                        task.row_count,
                        task.compute_sec,
                        task.shuffle_sec,
                        task.sink_wait_sec,
                        task.total_task_sec,
                    )
                )
        conn.executemany(
            """
            INSERT INTO partition_telemetry (
                run_id, strategy_name, partition_id, row_count,
                compute_sec, shuffle_sec, sink_wait_sec, total_task_sec
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            rows,
        )
        conn.commit()
    finally:
        conn.close()
    return target


def query_stage_skew_summary(db_path: str | Path, run_id: str) -> list[dict[str, Any]]:
    """Query per-strategy aggregates from SQL view v_stage_skew_summary."""
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute(
            """
            SELECT strategy_name, partitions, total_rows, max_partition_rows,
                   mean_task_sec, max_task_sec, sink_wait_fraction
            FROM v_stage_skew_summary
            WHERE run_id = ?
            ORDER BY strategy_name ASC
            """,
            (run_id,),
        ).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()
