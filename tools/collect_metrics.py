"""Collect verified metrics from tests, coverage, experiments, and git into docs/metrics.json."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
REPORTS_DIR = ROOT / "reports"
RESULTS_DIR = ROOT / "experiments" / "results"
DOCS_DIR = ROOT / "docs"


def _git_sha() -> str:
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"], cwd=ROOT, text=True
        ).strip()
    except Exception:
        return "unknown"


def collect() -> dict[str, Any]:
    cov = json.loads((REPORTS_DIR / "coverage.json").read_text(encoding="utf-8"))
    e1 = json.loads((RESULTS_DIR / "exp1_strategy_comparison.json").read_text(encoding="utf-8"))
    e2 = json.loads((RESULTS_DIR / "exp2_salt_factor_sweep.json").read_text(encoding="utf-8"))
    e3 = json.loads((RESULTS_DIR / "exp3_bottleneck_attribution.json").read_text(encoding="utf-8"))

    raw = e1["strategies"]["unpartitioned_skewed"]
    s2x = e1["strategies"]["scale_2x_workers"]
    salt = e1["strategies"]["salted_repartition"]
    th = e1["strategies"]["sink_throttled_salted"]

    metrics = {
        "repo": "beam-spark-skew-audit",
        "commit": _git_sha(),
        "tests_passed": int(cov["tests_passed"]),
        "tests_failed": int(cov["failures"]) + int(cov["errors"]),
        "line_coverage_pct": float(cov["coverage_line_pct"]),
        "daily_records": int(e1["daily_records"]),
        "raw_wall_sec": float(raw["wall_clock_sec"]),
        "raw_straggler_x": float(raw["straggler_ratio"]),
        "raw_gini": float(raw["partition_gini"]),
        "raw_worker_hrs": float(raw["worker_hours"]),
        "raw_idle_pct": float(raw["idle_worker_pct"]),
        "s2x_wall_sec": float(s2x["wall_clock_sec"]),
        "s2x_worker_hrs": float(s2x["worker_hours"]),
        "s2x_idle_pct": float(s2x["idle_worker_pct"]),
        "s2x_cost_mult": float(e1["scale_2x_cost_multiplier"]),
        "salt_wall_sec": float(salt["wall_clock_sec"]),
        "salt_straggler_x": float(salt["straggler_ratio"]),
        "salt_gini": float(salt["partition_gini"]),
        "salt_worker_hrs": float(salt["worker_hours"]),
        "salt_idle_pct": float(salt["idle_worker_pct"]),
        "salt_speedup_pct": float(e1["salt_speedup_pct"]),
        "th_wall_sec": float(th["wall_clock_sec"]),
        "th_worker_hrs": float(th["worker_hours"]),
        "th_sink_wait_frac": float(th["sink_wait_fraction"]),
        "th_slowdown_x": float(e1["sink_throttled_slowdown_vs_salted_x"]),
        "opt_salt_factor": int(e2["optimal_salt_factor"]),
        "opt_wall_sec": float(e2["optimal_wall_clock_sec"]),
        "oversalt_64_wall_sec": float(e2["oversalt_64_wall_clock_sec"]),
        "oversalt_penalty_sec": float(e2["oversalt_penalty_sec"]),
        "stage_auditor_acc_pct": float(e3["stage_auditor_accuracy_pct"]),
        "naive_wall_acc_pct": float(e3["naive_wall_clock_accuracy_pct"]),
    }

    DOCS_DIR.mkdir(parents=True, exist_ok=True)
    out = DOCS_DIR / "metrics.json"
    out.write_text(json.dumps(metrics, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote {out} ({len(metrics)} metrics).")
    return metrics


if __name__ == "__main__":
    collect()
