"""Run all deterministic skew experiments and emit JSON results."""

from __future__ import annotations

from experiments import (
    exp1_strategy_comparison,
    exp2_salt_factor_sweep,
    exp3_bottleneck_attribution,
)


def main() -> int:
    r1 = exp1_strategy_comparison.run_experiment()
    r2 = exp2_salt_factor_sweep.run_experiment()
    r3 = exp3_bottleneck_attribution.run_experiment()
    print(
        f"Exp1: 2x workers speedup={r1['scale_2x_speedup_pct']}% "
        f"(cost {r1['scale_2x_cost_multiplier']}x) | salt speedup={r1['salt_speedup_pct']}%"
    )
    print(
        f"Exp2: optimal salt={r2['optimal_salt_factor']} ({r2['optimal_wall_clock_sec']}s) "
        f"vs oversalt 64 ({r2['oversalt_64_wall_clock_sec']}s, +{r2['oversalt_penalty_sec']}s)"
    )
    print(
        f"Exp3: stage auditor={r3['stage_auditor_accuracy_pct']}% "
        f"vs naive wall-clock={r3['naive_wall_clock_accuracy_pct']}%"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
