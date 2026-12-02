"""Experiment 1: Compare unpartitioned skew, 2x worker scaling, salting, and sink throttling."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from beam_spark_skew_audit.auditor import STRATEGY_NAMES, run_skew_audit
from beam_spark_skew_audit.config import load_policy

ROOT = Path(__file__).resolve().parents[1]
RESULTS_DIR = ROOT / "experiments" / "results"


def run_experiment() -> dict[str, Any]:
    policy = load_policy(ROOT / "config" / "default_policy.json")
    report = run_skew_audit(policy)

    strategies = {
        name: {
            "workers": s.workers,
            "wall_clock_sec": s.wall_clock_sec,
            "straggler_ratio": s.straggler_ratio,
            "partition_gini": s.partition_gini,
            "worker_hours": s.worker_hours,
            "idle_worker_pct": s.idle_worker_pct,
            "sink_wait_fraction": s.sink_wait_fraction,
            "shuffle_gb": s.shuffle_gb,
            "diagnosed_bottleneck": s.diagnosed_bottleneck,
            "gate_passed": s.gate_passed,
        }
        for name, s in report.summaries.items()
    }

    raw = report.summaries["unpartitioned_skewed"]
    s2x = report.summaries["scale_2x_workers"]
    salt = report.summaries["salted_repartition"]
    th = report.summaries["sink_throttled_salted"]

    payload = {
        "experiment": "exp1_strategy_comparison",
        "seed": policy.seed,
        "daily_records": policy.pipeline.daily_records,
        "strategies": strategies,
        "scale_2x_speedup_pct": round(
            100.0 * (raw.wall_clock_sec - s2x.wall_clock_sec) / raw.wall_clock_sec, 2
        ),
        "scale_2x_cost_multiplier": round(s2x.worker_hours / raw.worker_hours, 2),
        "salt_speedup_pct": round(
            100.0 * (raw.wall_clock_sec - salt.wall_clock_sec) / raw.wall_clock_sec, 2
        ),
        "salt_cost_reduction_pct": round(
            100.0 * (raw.worker_hours - salt.worker_hours) / raw.worker_hours, 2
        ),
        "sink_throttled_slowdown_vs_salted_x": round(th.wall_clock_sec / salt.wall_clock_sec, 2),
        "strategy_order": list(STRATEGY_NAMES),
    }

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out = RESULTS_DIR / "exp1_strategy_comparison.json"
    out.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return payload


if __name__ == "__main__":
    print(json.dumps(run_experiment(), indent=2))
