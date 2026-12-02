"""Experiment 3: Root-cause attribution accuracy across 24 daily runs vs naive wall-clock alert."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from beam_spark_skew_audit.auditor import summarize_execution
from beam_spark_skew_audit.config import load_policy
from beam_spark_skew_audit.simulator import simulate_stage

ROOT = Path(__file__).resolve().parents[1]
RESULTS_DIR = ROOT / "experiments" / "results"


def run_experiment() -> dict[str, Any]:
    policy = load_policy(ROOT / "config" / "default_policy.json")
    cases: list[tuple[str, int, int, bool, float]] = []

    # 8 hot_key_skew runs, 8 sink_throttling runs, 8 balanced runs
    for i in range(8):
        cases.append(("hot_key_skew", 100 + i, 1, False, 0.35 + 0.03 * i))
        cases.append(("sink_throttling", 200 + i, 32, True, 0.30 + 0.02 * i))
        cases.append(("balanced", 300 + i, 32, False, 0.15 + 0.03 * i))

    correct_stage = 0
    naive_wall_correct = 0
    wall_threshold_sec = 160.0

    for truth, seed, salt, throttled, hot_share in cases:
        pol = policy.with_overrides(seed=seed, hot_key_share=hot_share, salt_factor=salt)
        ex = simulate_stage(
            pol.pipeline,
            strategy_name=f"case_{seed}",
            workers=pol.pipeline.base_workers,
            salt_factor=salt,
            sink_throttled=throttled,
            seed=seed,
        )
        s = summarize_execution(ex, pol)
        if s.diagnosed_bottleneck == truth:
            correct_stage += 1
        # Naive wall-clock alert flags any slow job (>160s) as hot_key_skew.
        naive_pred = "hot_key_skew" if s.wall_clock_sec > wall_threshold_sec else "balanced"
        if naive_pred == truth:
            naive_wall_correct += 1

    total = len(cases)
    payload = {
        "experiment": "exp3_bottleneck_attribution",
        "total_runs": total,
        "stage_auditor_correct": correct_stage,
        "stage_auditor_accuracy_pct": round(100.0 * correct_stage / total, 2),
        "naive_wall_clock_correct": naive_wall_correct,
        "naive_wall_clock_accuracy_pct": round(100.0 * naive_wall_correct / total, 2),
    }

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out = RESULTS_DIR / "exp3_bottleneck_attribution.json"
    out.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return payload


if __name__ == "__main__":
    print(json.dumps(run_experiment(), indent=2))
