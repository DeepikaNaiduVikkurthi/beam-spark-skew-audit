"""Validation-before-import adapters for optional PySpark and Apache Beam execution."""

from __future__ import annotations

from typing import Any


class AdapterValidationError(ValueError):
    """Raised when optional PySpark or Apache Beam adapters receive invalid parameters."""


def build_salted_spark_dataframe(
    df: Any,
    *,
    key_column: str,
    salt_factor: int,
) -> Any:
    """Validate key column and salt_factor BEFORE importing pyspark."""
    if df is None:
        raise AdapterValidationError("df must not be None")
    if not key_column or not key_column.strip():
        raise AdapterValidationError("key_column must be non-empty")
    if salt_factor < 2 or salt_factor > 512:
        raise AdapterValidationError("salt_factor must be in [2, 512]")

    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    salted = df.withColumn(
        "_salt", (F.abs(F.hash(F.col(key_column), F.monotonically_increasing_id())) % salt_factor)
    )
    return salted.repartition(salt_factor, F.col(key_column), F.col("_salt"))


def build_beam_skew_pipeline(
    input_uri: str,
    output_table: str,
    *,
    salt_factor: int = 16,
) -> Any:
    """Validate BigQuery/GCS URIs and salt_factor BEFORE importing apache_beam."""
    if not input_uri or not input_uri.strip():
        raise AdapterValidationError("input_uri must be non-empty")
    if ":" not in output_table or "." not in output_table:
        raise AdapterValidationError("output_table must follow project:dataset.table format")
    if salt_factor < 2 or salt_factor > 512:
        raise AdapterValidationError("salt_factor must be in [2, 512]")

    import apache_beam as beam  # type: ignore[import-not-found]

    pipeline = beam.Pipeline()
    _ = (
        pipeline
        | "ReadInput" >> beam.io.ReadFromText(input_uri)
        | "SaltKeys" >> beam.Map(lambda line: (hash(line) % salt_factor, line))
    )
    return pipeline
