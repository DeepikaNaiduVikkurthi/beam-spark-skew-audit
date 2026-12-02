# ADR-001: Stage-Level Straggler Ratio + Partition Gini Over Job Wall-Clock Alerts

- **Status**: Accepted
- **Date**: 2026-12-02

## Context
Daily PySpark and Apache Beam feature pipelines processing 5,000,000+ rows routinely alert on total job duration. When a single hot key captures 42% of daily records, doubling cluster workers (`16` to `32`) leaves wall-clock makespan completely unchanged (`355.32 s` vs `355.32 s`) while doubling cloud spend (`1.5792` to `3.1584` worker-hours, `2.00x` cost, `92.83%` idle workers). Conversely, when BigQuery or Redshift throttles concurrent writes, wall-clock duration spikes to `237.65 s` even with balanced partitions (`1.38x` straggler ratio).

## Decision
Classify every stage execution using three orthogonal telemetry signals: straggler ratio (`max_task_sec / p50_task_sec`), partition row-count Gini coefficient, and `sink_wait_fraction` (`sum(sink_wait_sec) / sum(total_task_sec)`).

## Consequences
- **Positive**: Root-cause attribution accuracy rises from `66.67%` (naive wall-clock alerting) to `100.00%` across 24 synthetic daily runs spanning hot-key skew, sink throttling, and balanced workloads.
- **Negative**: Requires capturing per-partition task duration and sink-wait counters rather than reading only job-level summary metrics.
