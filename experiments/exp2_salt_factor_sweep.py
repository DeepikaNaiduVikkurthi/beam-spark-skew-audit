"""Experiment 2: Salt factor sweep (1 to 64) exposing the shuffle fan-out vs skew U-curve."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from beam_spark_skew_audit.auditor import summarize_execution
from beam_spark_skew_audit.config import load_policy
from beam_spark_skew_audit.simulator import simulate_stage

ROOT = Path(__file__).resolve().parents[1]
RESULTS_DIR = ROOT / "experiments" / "results"
SALT_GRID = (1, 2, 4, 8, 16, 32, 48, 64)


def run_experiment() -> dict[str, Any]:
    policy = load_policy(ROOT / "config" / "default_policy.json")
    sweep: list[dict[str, Any]] = []

    for k in SALT_GRID:
        ex = simulate_stage(
            policy.pipeline,
            strategy_name=f"salt_{k}",
            workers=policy.pipeline.base_workers,
            salt_factor=k,
            sink_throttled=False,
            seed=policy.seed,
        )
        s = summarize_execution(ex, policy)
        sweep.append(
            {
                "salt_factor": k,
                "wall_clock_sec": s.wall_clock_sec,
                "straggler_ratio": s.straggler_ratio,
                "partition_gini": s.partition_gini,
                "worker_hours": s.worker_hours,
                "shuffle_gb": s.shuffle_gb,
                "gate_passed": s.gate_passed,
            }
        )

    best = min(sweep, key=lambda r: r["wall_clock_sec"])
    max_salt = sweep[-1]
    payload = {
        "experiment": "exp2_salt_factor_sweep",
        "seed": policy.seed,
        "sweep": sweep,
        "optimal_salt_factor": best["salt_factor"],
        "optimal_wall_clock_sec": best["wall_clock_sec"],
        "oversalt_64_wall_clock_sec": max_salt["wall_clock_sec"],
        "oversalt_64_shuffle_gb": max_salt["shuffle_gb"],
        "oversalt_penalty_sec": round(max_salt["wall_clock_sec"] - best["wall_clock_sec"], 2),
    }

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out = RESULTS_DIR / "exp2_salt_factor_sweep.json"
    out.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return payload


if __name__ == "__main__":
    print(json.dumps(run_experiment(), indent=2))
