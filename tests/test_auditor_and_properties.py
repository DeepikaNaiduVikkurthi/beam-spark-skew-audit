"""Unit and property tests for Gini, bottleneck attribution, and comparative skew audits."""

from __future__ import annotations

import unittest
from pathlib import Path

from beam_spark_skew_audit.auditor import (
    STRATEGY_NAMES,
    diagnose_bottleneck,
    gini_coefficient,
    run_skew_audit,
)
from beam_spark_skew_audit.config import StagePolicy, load_policy

ROOT = Path(__file__).resolve().parents[1]


class TestAuditor(unittest.TestCase):
    def setUp(self) -> None:
        self.policy = load_policy(ROOT / "config" / "default_policy.json")
        self.report = run_skew_audit(self.policy)

    def test_four_strategies_present(self) -> None:
        self.assertEqual(tuple(self.report.summaries.keys()), STRATEGY_NAMES)

    def test_scale_2x_workers_burns_2x_worker_hours_without_speedup(self) -> None:
        raw = self.report.summaries["unpartitioned_skewed"]
        s2x = self.report.summaries["scale_2x_workers"]
        self.assertAlmostEqual(raw.wall_clock_sec, s2x.wall_clock_sec, places=2)
        self.assertAlmostEqual(s2x.worker_hours / raw.worker_hours, 2.0, places=2)
        self.assertEqual(s2x.diagnosed_bottleneck, "hot_key_skew")
        self.assertFalse(s2x.gate_passed)

    def test_salted_repartition_beats_unpartitioned_and_passes_gate(self) -> None:
        raw = self.report.summaries["unpartitioned_skewed"]
        salt = self.report.summaries["salted_repartition"]
        self.assertLess(salt.wall_clock_sec, raw.wall_clock_sec * 0.4)
        self.assertLess(salt.worker_hours, raw.worker_hours * 0.4)
        self.assertLess(salt.straggler_ratio, 2.5)
        self.assertEqual(salt.diagnosed_bottleneck, "balanced")
        self.assertTrue(salt.gate_passed)

    def test_sink_throttled_salted_is_diagnosed_as_sink_throttling(self) -> None:
        th = self.report.summaries["sink_throttled_salted"]
        salt = self.report.summaries["salted_repartition"]
        self.assertEqual(th.diagnosed_bottleneck, "sink_throttling")
        self.assertFalse(th.gate_passed)
        self.assertGreater(th.wall_clock_sec, salt.wall_clock_sec * 1.8)
        self.assertGreater(th.sink_wait_fraction, 0.50)

    def test_gini_uniform_is_zero(self) -> None:
        self.assertAlmostEqual(gini_coefficient([10.0] * 16), 0.0, places=4)

    def test_gini_empty_and_zero_sum(self) -> None:
        self.assertEqual(gini_coefficient([]), 0.0)
        self.assertEqual(gini_coefficient([0.0, 0.0]), 0.0)

    def test_gini_concentrated_approaches_one(self) -> None:
        vals = [0.0] * 63 + [1000.0]
        self.assertGreater(gini_coefficient(vals), 0.95)

    def test_diagnose_bottleneck_branches(self) -> None:
        self.assertEqual(
            diagnose_bottleneck(straggler_ratio=10.0, partition_gini=0.45, sink_wait_fraction=0.1),
            "hot_key_skew",
        )
        self.assertEqual(
            diagnose_bottleneck(straggler_ratio=1.3, partition_gini=0.20, sink_wait_fraction=0.62),
            "sink_throttling",
        )
        self.assertEqual(
            diagnose_bottleneck(straggler_ratio=1.2, partition_gini=0.15, sink_wait_fraction=0.12),
            "balanced",
        )


def _make_seed_property_test(seed: int):
    def _test(self: unittest.TestCase) -> None:
        pol = StagePolicy(seed=seed)
        rep = run_skew_audit(pol)
        raw = rep.summaries["unpartitioned_skewed"]
        s2x = rep.summaries["scale_2x_workers"]
        salt = rep.summaries["salted_repartition"]
        th = rep.summaries["sink_throttled_salted"]
        self.assertEqual(raw.diagnosed_bottleneck, "hot_key_skew")
        self.assertEqual(s2x.diagnosed_bottleneck, "hot_key_skew")
        self.assertEqual(salt.diagnosed_bottleneck, "balanced")
        self.assertEqual(th.diagnosed_bottleneck, "sink_throttling")
        self.assertTrue(salt.gate_passed)
        self.assertFalse(th.gate_passed)
        self.assertAlmostEqual(s2x.worker_hours, raw.worker_hours * 2.0, places=3)

    return _test


for _s in range(1, 41):
    setattr(TestAuditor, f"test_multiseed_invariants_{_s:02d}", _make_seed_property_test(_s))


if __name__ == "__main__":
    unittest.main()
