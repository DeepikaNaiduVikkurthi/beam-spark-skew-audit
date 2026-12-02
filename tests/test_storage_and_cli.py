"""Tests for SQLite stage telemetry ledger, SQL view parity, and CLI exit codes."""

from __future__ import annotations

import io
import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

from beam_spark_skew_audit.auditor import STRATEGY_NAMES, run_skew_audit
from beam_spark_skew_audit.cli import main
from beam_spark_skew_audit.config import load_policy
from beam_spark_skew_audit.storage import persist_skew_report, query_stage_skew_summary

ROOT = Path(__file__).resolve().parents[1]


class TestStorageAndCLI(unittest.TestCase):
    def test_persist_and_sql_view_parity(self) -> None:
        policy = load_policy(ROOT / "config" / "default_policy.json")
        report = run_skew_audit(policy)
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "skew.db"
            persist_skew_report(report, db_path, run_id="r1")
            persist_skew_report(report, db_path, run_id="r1")  # idempotent
            rows = query_stage_skew_summary(db_path, "r1")

        self.assertEqual(len(rows), 4)
        by_name = {r["strategy_name"]: r for r in rows}
        for name in STRATEGY_NAMES:
            s = report.summaries[name]
            row = by_name[name]
            self.assertEqual(row["partitions"], 64)
            self.assertEqual(row["total_rows"], 5_000_000)
            self.assertAlmostEqual(row["mean_task_sec"], s.mean_task_sec, places=1)
            self.assertAlmostEqual(row["max_task_sec"], s.max_task_sec, places=1)
            self.assertAlmostEqual(row["sink_wait_fraction"], s.sink_wait_fraction, places=3)

    def test_cli_compare(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = main(["audit", "--compare"])
        self.assertEqual(rc, 0)
        out = buf.getvalue()
        self.assertIn("unpartitioned_skewed", out)
        self.assertIn("scale_2x_workers", out)
        self.assertIn("salted_repartition", out)
        self.assertIn("sink_throttled_salted", out)

    def test_cli_json_and_sqlite_out(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "cli.db"
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = main(["audit", "--json", "--sqlite-out", str(db)])
            self.assertEqual(rc, 0)
            payload = json.loads(buf.getvalue())
            self.assertEqual(payload["daily_records"], 5_000_000)
            self.assertTrue(db.exists())

    def test_cli_gate_strategy_exit_codes(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc_fail = main(["audit", "--gate-strategy", "scale_2x_workers"])
            rc_th = main(["audit", "--gate-strategy", "sink_throttled_salted"])
            rc_pass = main(["audit", "--gate-strategy", "salted_repartition"])
        self.assertEqual(rc_fail, 2)
        self.assertEqual(rc_th, 2)
        self.assertEqual(rc_pass, 0)

    def test_cli_bad_policy_returns_3(self) -> None:
        err = io.StringIO()
        with redirect_stderr(err):
            rc = main(["audit", "--policy", "/missing/policy.json"])
        self.assertEqual(rc, 3)
        self.assertIn("Policy error", err.getvalue())


if __name__ == "__main__":
    unittest.main()
