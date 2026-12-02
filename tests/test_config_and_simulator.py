"""Tests for StagePolicy validation and 5M-row daily stage simulator."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from beam_spark_skew_audit.config import (
    GateConfig,
    PipelineConfig,
    PolicyError,
    StagePolicy,
    load_policy,
)
from beam_spark_skew_audit.simulator import simulate_stage

ROOT = Path(__file__).resolve().parents[1]


class TestConfig(unittest.TestCase):
    def test_load_default_policy(self) -> None:
        p = load_policy(ROOT / "config" / "default_policy.json")
        self.assertEqual(p.seed, 42)
        self.assertEqual(p.pipeline.daily_records, 5_000_000)
        self.assertEqual(p.pipeline.num_partitions, 64)
        self.assertEqual(p.pipeline.salt_factor, 32)

    def test_missing_file_raises(self) -> None:
        with self.assertRaises(PolicyError):
            load_policy("/nonexistent/policy.json")

    def test_invalid_json_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fp = Path(tmp) / "bad.json"
            fp.write_text("{bad", encoding="utf-8")
            with self.assertRaises(PolicyError):
                load_policy(fp)

    def test_non_dict_root_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fp = Path(tmp) / "arr.json"
            fp.write_text("[1, 2]", encoding="utf-8")
            with self.assertRaises(PolicyError):
                load_policy(fp)

    def test_invalid_section_type_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fp = Path(tmp) / "sec.json"
            fp.write_text(json.dumps({"pipeline": "invalid"}), encoding="utf-8")
            with self.assertRaises(PolicyError):
                load_policy(fp)

    def test_invalid_field_type_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fp = Path(tmp) / "val.json"
            fp.write_text(json.dumps({"seed": "not-an-int"}), encoding="utf-8")
            with self.assertRaises(PolicyError):
                load_policy(fp)

    def test_negative_seed_raises(self) -> None:
        with self.assertRaises(PolicyError):
            StagePolicy(seed=-1).validate()

    def test_invalid_daily_records_raises(self) -> None:
        for bad in (100, 900_000_000):
            with self.assertRaises(PolicyError):
                StagePolicy(pipeline=PipelineConfig(daily_records=bad)).validate()

    def test_invalid_num_partitions_raises(self) -> None:
        for bad in (2, 10000):
            with self.assertRaises(PolicyError):
                StagePolicy(pipeline=PipelineConfig(num_partitions=bad)).validate()

    def test_invalid_base_workers_raises(self) -> None:
        for bad in (1, 2000):
            with self.assertRaises(PolicyError):
                StagePolicy(pipeline=PipelineConfig(base_workers=bad)).validate()

    def test_invalid_hot_key_share_raises(self) -> None:
        for bad in (-0.1, 0.95):
            with self.assertRaises(PolicyError):
                StagePolicy(pipeline=PipelineConfig(hot_key_share=bad)).validate()

    def test_invalid_salt_factor_raises(self) -> None:
        for bad in (0, 65):
            with self.assertRaises(PolicyError):
                StagePolicy(pipeline=PipelineConfig(salt_factor=bad)).validate()

    def test_invalid_sink_quota_raises(self) -> None:
        with self.assertRaises(PolicyError):
            StagePolicy(pipeline=PipelineConfig(sink_quota_rows_per_sec=100)).validate()

    def test_invalid_gates_raise(self) -> None:
        with self.assertRaises(PolicyError):
            StagePolicy(gates=GateConfig(max_straggler_ratio=0.5)).validate()
        with self.assertRaises(PolicyError):
            StagePolicy(gates=GateConfig(max_idle_worker_pct=99.0)).validate()

    def test_with_overrides(self) -> None:
        p = StagePolicy()
        p2 = p.with_overrides(
            seed=9, hot_key_share=0.25, salt_factor=16, sink_quota_rows_per_sec=50000
        )
        self.assertEqual(p2.seed, 9)
        self.assertAlmostEqual(p2.pipeline.hot_key_share, 0.25)
        self.assertEqual(p2.pipeline.salt_factor, 16)
        self.assertEqual(p2.pipeline.sink_quota_rows_per_sec, 50000)


class TestSimulator(unittest.TestCase):
    def test_row_conservation(self) -> None:
        cfg = PipelineConfig()
        ex = simulate_stage(
            cfg, strategy_name="salted", workers=16, salt_factor=32, sink_throttled=False, seed=42
        )
        self.assertEqual(len(ex.tasks), cfg.num_partitions)
        self.assertEqual(sum(t.row_count for t in ex.tasks), cfg.daily_records)

    def test_determinism(self) -> None:
        cfg = PipelineConfig()
        e1 = simulate_stage(
            cfg, strategy_name="s", workers=16, salt_factor=1, sink_throttled=False, seed=42
        )
        e2 = simulate_stage(
            cfg, strategy_name="s", workers=16, salt_factor=1, sink_throttled=False, seed=42
        )
        self.assertEqual(e1, e2)

    def test_hot_key_lands_on_partition_zero_without_salt(self) -> None:
        cfg = PipelineConfig(daily_records=1_000_000, num_partitions=64, hot_key_share=0.42)
        ex = simulate_stage(
            cfg, strategy_name="raw", workers=16, salt_factor=1, sink_throttled=False, seed=42
        )
        self.assertGreater(ex.tasks[0].row_count, 420_000)

    def test_sink_throttling_increases_sink_wait(self) -> None:
        cfg = PipelineConfig()
        e_ok = simulate_stage(
            cfg, strategy_name="ok", workers=16, salt_factor=32, sink_throttled=False, seed=42
        )
        e_th = simulate_stage(
            cfg, strategy_name="th", workers=16, salt_factor=32, sink_throttled=True, seed=42
        )
        self.assertGreater(e_th.wall_clock_sec, e_ok.wall_clock_sec * 1.8)
        self.assertGreater(
            sum(t.sink_wait_sec for t in e_th.tasks),
            sum(t.sink_wait_sec for t in e_ok.tasks) * 5.0,
        )


if __name__ == "__main__":
    unittest.main()
