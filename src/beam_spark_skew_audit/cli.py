"""Command-line interface for PySpark/Beam stage skew vs sink-throttling audits.

Exit codes:
  0  Audit succeeded and gated strategy passed all skew and idle-worker limits.
  2  Selected --gate-strategy failed skew, idle-worker, or bottleneck attribution gate.
  3  Policy validation error.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from beam_spark_skew_audit.auditor import STRATEGY_NAMES, SkewAuditReport, run_skew_audit
from beam_spark_skew_audit.config import PolicyError, StagePolicy, load_policy
from beam_spark_skew_audit.storage import persist_skew_report

DEFAULT_POLICY_PATH = Path(__file__).resolve().parents[2] / "config" / "default_policy.json"


def _format_report(report: SkewAuditReport) -> str:
    p = report.policy.pipeline
    lines = [
        "Beam / PySpark Daily Stage Skew & Sink-Throttling Audit",
        (
            f"Workload: {p.daily_records:,} rows | {p.num_partitions} partitions | "
            f"base_workers={p.base_workers} | hot_key_share={p.hot_key_share:.0%} | "
            f"salt_factor={p.salt_factor}"
        ),
        "",
        (
            f"{'Strategy':<23} {'Wall(s)':>8} {'Max/p50':>8} {'Gini':>7} "
            f"{'WrkHrs':>8} {'Idle%':>7} {'Bottleneck':<16}"
        ),
        f"{'-' * 23} {'-' * 8} {'-' * 8} {'-' * 7} {'-' * 8} {'-' * 7} {'-' * 16}",
    ]
    for name in STRATEGY_NAMES:
        s = report.summaries[name]
        lines.append(
            f"{name:<23} {s.wall_clock_sec:>8.2f} {s.straggler_ratio:>7.2f}x "
            f"{s.partition_gini:>7.4f} {s.worker_hours:>8.4f} {s.idle_worker_pct:>6.2f}% "
            f"{s.diagnosed_bottleneck:<16}"
        )
    return "\n".join(lines)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="beam-spark-skew-audit",
        description="Stage-level hot-key skew vs sink-throttling auditor.",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    audit_p = sub.add_parser("audit", help="Run comparative skew audit.")
    audit_p.add_argument("--policy", default=str(DEFAULT_POLICY_PATH))
    audit_p.add_argument("--salt-factor", type=int, default=None)
    audit_p.add_argument("--compare", action="store_true")
    audit_p.add_argument("--json", action="store_true", dest="as_json")
    audit_p.add_argument("--sqlite-out", type=str, default=None)
    audit_p.add_argument("--gate-strategy", choices=STRATEGY_NAMES, default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint returning strict exit codes."""
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        policy: StagePolicy = load_policy(args.policy)
        policy = policy.with_overrides(salt_factor=args.salt_factor)
    except PolicyError as exc:
        print(f"Policy error: {exc}", file=sys.stderr)
        return 3

    report = run_skew_audit(policy)
    if args.sqlite_out:
        persist_skew_report(report, args.sqlite_out, run_id="cli-skew-audit")

    if args.as_json:
        payload = {
            "daily_records": policy.pipeline.daily_records,
            "strategies": {
                k: {
                    "wall_clock_sec": v.wall_clock_sec,
                    "straggler_ratio": v.straggler_ratio,
                    "partition_gini": v.partition_gini,
                    "worker_hours": v.worker_hours,
                    "idle_worker_pct": v.idle_worker_pct,
                    "sink_wait_fraction": v.sink_wait_fraction,
                    "shuffle_gb": v.shuffle_gb,
                    "diagnosed_bottleneck": v.diagnosed_bottleneck,
                    "gate_passed": v.gate_passed,
                }
                for k, v in report.summaries.items()
            },
        }
        print(json.dumps(payload, indent=2))
    else:
        print(_format_report(report))

    if args.gate_strategy is not None:
        if not report.summaries[args.gate_strategy].gate_passed:
            return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
