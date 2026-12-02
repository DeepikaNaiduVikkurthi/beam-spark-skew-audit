"""Deterministic 5M-row daily feature pipeline stage simulator (Spark / Dataflow model).

Simulates per-partition task execution across four execution regimes:
1. unpartitioned_skewed: single hot key lands on partition 0 (42% of daily records).
2. scale_2x_workers: doubles worker pool (16 -> 32) without fixing hot-key partition skew.
3. salted_repartition: splits hot key across salt_factor partitions with shuffle fan-out.
4. sink_throttled_salted: salted partitions writing into a quota-throttled BigQuery/Redshift sink.
"""

from __future__ import annotations

import math
import random
from dataclasses import dataclass

from beam_spark_skew_audit.config import PipelineConfig


@dataclass(frozen=True)
class PartitionTask:
    """Execution telemetry for a single Spark/Beam task partition."""

    partition_id: int
    row_count: int
    compute_sec: float
    shuffle_sec: float
    sink_wait_sec: float
    total_task_sec: float


@dataclass(frozen=True)
class StageExecution:
    """Complete simulated stage execution across all partitions and workers."""

    strategy_name: str
    workers: int
    salt_factor_used: int
    sink_throttled: bool
    shuffle_gb: float
    wall_clock_sec: float
    worker_hours: float
    tasks: tuple[PartitionTask, ...]


def _schedule_makespan(task_durations: list[float], workers: int) -> float:
    """Greedy LPT-style parallel task scheduling makespan across `workers` slots."""
    slots = [0.0] * workers
    # Spark/Beam schedules longest tasks or hash-order tasks across worker slots.
    for dur in sorted(task_durations, reverse=True):
        min_idx = min(range(workers), key=lambda i: slots[i])
        slots[min_idx] += dur
    return round(max(slots), 2)


def _distribute_rows(
    total_rows: int,
    num_partitions: int,
    hot_key_share: float,
    salt_factor: int,
    rng: random.Random,
) -> list[int]:
    """Distribute daily records across partitions with hot-key skew and optional salting."""
    hot_rows = int(round(total_rows * hot_key_share))
    cold_rows = total_rows - hot_rows

    # Mild natural jitter across cold partitions.
    weights = [max(0.4, rng.gauss(1.0, 0.08)) for _ in range(num_partitions)]
    w_sum = sum(weights)
    counts = [int(round(cold_rows * (w / w_sum))) for w in weights]

    # Distribute hot rows evenly across `salt_factor` partitions.
    per_salt = hot_rows // salt_factor
    rem = hot_rows - per_salt * salt_factor
    for idx in range(salt_factor):
        counts[idx] += per_salt + (1 if idx < rem else 0)

    # Adjust rounding residual on last partition so sum == total_rows.
    diff = total_rows - sum(counts)
    counts[-1] += diff
    return counts


def simulate_stage(
    config: PipelineConfig,
    *,
    strategy_name: str,
    workers: int,
    salt_factor: int,
    sink_throttled: bool,
    seed: int = 42,
) -> StageExecution:
    """Simulate a single stage execution with compute, shuffle fan-out, and sink wait."""
    rng = random.Random(seed)
    row_counts = _distribute_rows(
        total_rows=config.daily_records,
        num_partitions=config.num_partitions,
        hot_key_share=config.hot_key_share,
        salt_factor=salt_factor,
        rng=rng,
    )

    # Throughput constants calibrated to a 5M-row daily feature join/aggregation stage.
    compute_rows_per_sec = 9_500.0
    shuffle_rows_per_sec = 22_000.0
    bytes_per_row = 240.0

    # Extra salt fan-out overhead: broadcast/explode + two-stage re-aggregation penalty.
    salt_fanout_multiplier = (
        1.0 + 0.018 * math.log2(max(1, salt_factor)) + 0.004 * (salt_factor - 1)
    )
    two_stage_agg_sec = 0.45 * (salt_factor - 1) if salt_factor > 1 else 0.0

    tasks: list[PartitionTask] = []
    for pid, rows in enumerate(row_counts):
        jitter = rng.uniform(0.96, 1.04)
        compute_sec = (rows / compute_rows_per_sec) * jitter
        shuffle_sec = (
            (rows / shuffle_rows_per_sec) * salt_fanout_multiplier + two_stage_agg_sec
        ) * jitter
        if sink_throttled:
            # Shared downstream BigQuery/Redshift quota throttles concurrent writers.
            per_worker_quota = max(250.0, config.sink_quota_rows_per_sec / workers)
            sink_wait_sec = (rows / per_worker_quota) * 0.92 * jitter
        else:
            sink_wait_sec = (rows / 95_000.0) * jitter

        total_sec = compute_sec + shuffle_sec + sink_wait_sec
        tasks.append(
            PartitionTask(
                partition_id=pid,
                row_count=rows,
                compute_sec=round(compute_sec, 2),
                shuffle_sec=round(shuffle_sec, 2),
                sink_wait_sec=round(sink_wait_sec, 2),
                total_task_sec=round(total_sec, 2),
            )
        )

    wall_clock_sec = _schedule_makespan([t.total_task_sec for t in tasks], workers)
    # Cloud billing charges all allocated workers for the stage wall-clock makespan.
    worker_hours = round((workers * wall_clock_sec) / 3600.0, 4)
    shuffle_gb = round(
        (config.daily_records * bytes_per_row * salt_fanout_multiplier) / (1024.0**3),
        3,
    )

    return StageExecution(
        strategy_name=strategy_name,
        workers=workers,
        salt_factor_used=salt_factor,
        sink_throttled=sink_throttled,
        shuffle_gb=shuffle_gb,
        wall_clock_sec=wall_clock_sec,
        worker_hours=worker_hours,
        tasks=tuple(tasks),
    )
