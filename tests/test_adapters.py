"""Validation-before-import tests for optional PySpark and Apache Beam adapters."""

from __future__ import annotations

import unittest

from beam_spark_skew_audit.adapters import (
    AdapterValidationError,
    build_beam_skew_pipeline,
    build_salted_spark_dataframe,
)


class TestAdapters(unittest.TestCase):
    def test_spark_none_df_raises_before_import(self) -> None:
        with self.assertRaises(AdapterValidationError):
            build_salted_spark_dataframe(None, key_column="user_id", salt_factor=16)

    def test_spark_blank_key_column_raises_before_import(self) -> None:
        with self.assertRaises(AdapterValidationError):
            build_salted_spark_dataframe(object(), key_column="  ", salt_factor=16)

    def test_spark_invalid_salt_factor_raises_before_import(self) -> None:
        for bad in (1, 0, 1000):
            with self.assertRaises(AdapterValidationError):
                build_salted_spark_dataframe(object(), key_column="user_id", salt_factor=bad)

    def test_spark_missing_dependency_raises_module_not_found(self) -> None:
        with self.assertRaises(ModuleNotFoundError):
            build_salted_spark_dataframe(object(), key_column="user_id", salt_factor=16)

    def test_beam_blank_uri_raises_before_import(self) -> None:
        with self.assertRaises(AdapterValidationError):
            build_beam_skew_pipeline(" ", "proj:ds.tbl", salt_factor=16)

    def test_beam_invalid_table_raises_before_import(self) -> None:
        with self.assertRaises(AdapterValidationError):
            build_beam_skew_pipeline("gs://bucket/in.jsonl", "invalid_table", salt_factor=16)

    def test_beam_invalid_salt_raises_before_import(self) -> None:
        with self.assertRaises(AdapterValidationError):
            build_beam_skew_pipeline("gs://bucket/in.jsonl", "proj:ds.tbl", salt_factor=1)

    def test_beam_missing_dependency_raises_module_not_found(self) -> None:
        with self.assertRaises(ModuleNotFoundError):
            build_beam_skew_pipeline("gs://bucket/in.jsonl", "proj:ds.tbl", salt_factor=16)


if __name__ == "__main__":
    unittest.main()
