"""Stage-level skew metrics, Gini coefficient, bottleneck attribution, and policy gates."""

from __future__ import annotations

from dataclasses import dataclass

from beam_spark_skew_audit.config import StagePolicy
from beam_spark_skew_audit.simulator import StageExecution, simulate_stage

STRATEGY_NAMES = (
    "unpartitioned_skewed",
    "scale_2x_workers",
    "salted_repartition",
    "sink_throttled_salted",
)


@dataclass(frozen=True)
class StrategySummary:
    """Telemetry summary and root-cause attribution for one pipeline strategy."""

    strategy_name: str
    workers: int
    salt_factor_used: int
    wall_clock_sec: float
    mean_task_sec: float
    p50_task_sec: float
    p99_task_sec: float
    max_task_sec: float
    straggler_ratio: float
    partition_gini: float
    sink_wait_fraction: float
    worker_hours: float
    idle_worker_pct: float
    shuffle_gb: float
    diagnosed_bottleneck: str
    gate_passed: bool


@dataclass(frozen=True)
class SkewAuditReport:
    """Complete comparative skew audit across all four execution strategies."""

    policy: StagePolicy
    executions: dict[str, StageExecution]
    summaries: dict[str, StrategySummary]


def gini_coefficient(values: list[float]) -> float:
    """Compute exact Gini inequality index in [0, 1] over non-negative partition loads."""
    n = len(values)
    if n == 0:
        return 0.0
    total = sum(values)
    if total <= 0.0:
        return 0.0
    ordered = sorted(values)
    weighted_sum = sum((idx + 1) * val for idx, val in enumerate(ordered))
    gini = (2.0 * weighted_sum) / (n * total) - (n + 1.0) / n
    return round(max(0.0, min(1.0, gini)), 4)


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    k = (len(sorted_vals) - 1) * (pct / 100.0)
    lo = int(k)
    hi = min(len(sorted_vals) - 1, lo + 1)
    frac = k - lo
    return round(sorted_vals[lo] + frac * (sorted_vals[hi] - sorted_vals[lo]), 2)


def diagnose_bottleneck(
    *,
    straggler_ratio: float,
    partition_gini: float,
    sink_wait_fraction: float,
) -> str:
    """Separate hot-key partition skew from downstream sink throttling or balanced load."""
    if straggler_ratio >= 2.5 and partition_gini >= 0.30:
        return "hot_key_skew"
    if sink_wait_fraction >= 0.45:
        return "sink_throttling"
    return "balanced"


def summarize_execution(execution: StageExecution, policy: StagePolicy) -> StrategySummary:
    """Compute tail ratios, Gini, idle worker waste, and root-cause attribution."""
    durs = sorted(t.total_task_sec for t in execution.tasks)
    rows = [float(t.row_count) for t in execution.tasks]
    total_task_sec = sum(durs)
    mean_sec = round(total_task_sec / len(durs), 2)
    p50 = _percentile(durs, 50.0)
    p99 = _percentile(durs, 99.0)
    max_sec = round(durs[-1], 2)
    straggler_ratio = round(max_sec / p50, 2) if p50 > 0 else 0.0
    gini = gini_coefficient(rows)

    total_sink = sum(t.sink_wait_sec for t in execution.tasks)
    sink_frac = round(total_sink / total_task_sec, 4) if total_task_sec > 0 else 0.0

    capacity_sec = execution.workers * execution.wall_clock_sec
    idle_pct = round(max(0.0, 100.0 * (1.0 - total_task_sec / capacity_sec)), 2)

    bottleneck = diagnose_bottleneck(
        straggler_ratio=straggler_ratio,
        partition_gini=gini,
        sink_wait_fraction=sink_frac,
    )
    gate_passed = (
        straggler_ratio <= policy.gates.max_straggler_ratio
        and idle_pct <= policy.gates.max_idle_worker_pct
        and bottleneck == "balanced"
    )

    return StrategySummary(
        strategy_name=execution.strategy_name,
        workers=execution.workers,
        salt_factor_used=execution.salt_factor_used,
        wall_clock_sec=execution.wall_clock_sec,
        mean_task_sec=mean_sec,
        p50_task_sec=p50,
        p99_task_sec=p99,
        max_task_sec=max_sec,
        straggler_ratio=straggler_ratio,
        partition_gini=gini,
        sink_wait_fraction=sink_frac,
        worker_hours=execution.worker_hours,
        idle_worker_pct=idle_pct,
        shuffle_gb=execution.shuffle_gb,
        diagnosed_bottleneck=bottleneck,
        gate_passed=gate_passed,
    )


def run_skew_audit(policy: StagePolicy) -> SkewAuditReport:
    """Run all four comparative execution strategies on the configured 5M-row daily stage."""
    policy.validate()
    p = policy.pipeline

    specs = (
        ("unpartitioned_skewed", p.base_workers, 1, False),
        ("scale_2x_workers", p.base_workers * 2, 1, False),
        ("salted_repartition", p.base_workers, p.salt_factor, False),
        ("sink_throttled_salted", p.base_workers, p.salt_factor, True),
    )

    executions: dict[str, StageExecution] = {}
    summaries: dict[str, StrategySummary] = {}
    for name, workers, salt, throttled in specs:
        ex = simulate_stage(
            p,
            strategy_name=name,
            workers=workers,
            salt_factor=salt,
            sink_throttled=throttled,
            seed=policy.seed,
        )
        executions[name] = ex
        summaries[name] = summarize_execution(ex, policy)

    return SkewAuditReport(policy=policy, executions=executions, summaries=summaries)
