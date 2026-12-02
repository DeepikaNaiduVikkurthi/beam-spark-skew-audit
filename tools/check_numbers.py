"""Verify every published metric in docs/metrics.json appears verbatim in README.md."""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
METRICS_PATH = ROOT / "docs" / "metrics.json"
README_PATH = ROOT / "README.md"

CHECK_SPECS: tuple[tuple[str, str], ...] = (
    ("tests_passed", "{val}"),
    ("line_coverage_pct", "{val:.2f}%"),
    ("raw_wall_sec", "{val:.2f} s"),
    ("raw_straggler_x", "{val:.2f}x"),
    ("raw_gini", "{val:.4f}"),
    ("raw_worker_hrs", "{val:.4f}"),
    ("raw_idle_pct", "{val:.2f}%"),
    ("s2x_worker_hrs", "{val:.4f}"),
    ("s2x_idle_pct", "{val:.2f}%"),
    ("s2x_cost_mult", "{val:.2f}x"),
    ("salt_wall_sec", "{val:.2f} s"),
    ("salt_straggler_x", "{val:.2f}x"),
    ("salt_gini", "{val:.4f}"),
    ("salt_worker_hrs", "{val:.4f}"),
    ("salt_idle_pct", "{val:.2f}%"),
    ("salt_speedup_pct", "{val:.2f}%"),
    ("th_wall_sec", "{val:.2f} s"),
    ("th_worker_hrs", "{val:.4f}"),
    ("th_slowdown_x", "{val:.2f}x"),
    ("opt_wall_sec", "{val:.2f} s"),
    ("oversalt_64_wall_sec", "{val:.2f} s"),
    ("oversalt_penalty_sec", "{val:.2f} s"),
    ("stage_auditor_acc_pct", "{val:.2f}%"),
    ("naive_wall_acc_pct", "{val:.2f}%"),
)


def main() -> int:
    if not METRICS_PATH.is_file() or not README_PATH.is_file():
        print("ERROR: missing docs/metrics.json or README.md", file=sys.stderr)
        return 1

    metrics = json.loads(METRICS_PATH.read_text(encoding="utf-8"))
    readme = README_PATH.read_text(encoding="utf-8")

    missing = []
    for key, fmt in CHECK_SPECS:
        expected = fmt.format(val=metrics[key])
        if expected not in readme:
            missing.append(f"{key} (expected '{expected}')")

    if missing:
        print("NUMBERS CHECK FAILED:", file=sys.stderr)
        for item in missing:
            print(f"  - {item}", file=sys.stderr)
        return 1

    print(f"Numbers check passed ({len(CHECK_SPECS)} anchored receipts verified in README.md).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
