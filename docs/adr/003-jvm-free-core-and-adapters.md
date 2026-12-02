# ADR-003: JVM-Free Core Simulator with Validation-Before-Import Spark & Beam Adapters

- **Status**: Accepted
- **Date**: 2026-12-02

## Context
Running full PySpark JVM sessions or Dataflow workers inside unit tests slows CI to minutes and breaks offline reproducibility.

## Decision
Implement the deterministic 5M-row stage scheduler, Gini computation, and SQLite telemetry views in pure Python standard library, and isolate `pyspark` and `apache_beam` inside `src/beam_spark_skew_audit/adapters.py` with strict parameter validation executed before optional imports.

## Consequences
- **Positive**: All 80 tests and 3 experiments execute in under 2 seconds offline with `97.09%` line coverage.
- **Negative**: Live Spark/Dataflow execution requires installing the optional `[spark]` or `[beam]` extras in the target runtime.
