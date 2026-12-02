<p align="center">
  <img src="docs/assets/hero.svg" alt="beam-spark-skew-audit hero banner" width="100%" />
</p>

<p align="center">
  <a href="https://github.com/deepikanaiduv/beam-spark-skew-audit/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/deepikanaiduv/beam-spark-skew-audit/ci.yml?branch=main&label=CI&style=flat-square" alt="CI" /></a>
  <img src="https://img.shields.io/badge/tests-80%20passing-16a34a?style=flat-square" alt="Tests" />
  <img src="https://img.shields.io/badge/coverage-97.09%25-2563eb?style=flat-square" alt="Coverage" />
  <img src="https://img.shields.io/badge/python-3.11%20%7C%203.12-3776ab?style=flat-square" alt="Python" />
  <img src="https://img.shields.io/badge/license-MIT-64748b?style=flat-square" alt="License" />
</p>

# beam-spark-skew-audit

**Stage-level hot-key skew vs. downstream sink-throttling diagnostics for 5M-row daily PySpark and Apache Beam pipelines.**

Job-level wall-clock duration and mean task time cannot separate hot-key partition skew from downstream BigQuery or Redshift write throttling. When a single hot key carries 42% of a 5,000,000-row daily feature pipeline, doubling cluster workers (`16` to `32`) produces `0.00%` speedup (`355.32 s` unchanged) while burning `2.00x` cloud worker-hours (`1.5792` to `3.1584`, `92.83%` idle workers). Conversely, key salting slashes hot-key wall-clock time by `69.21%`, yet fails to accelerate a sink-throttled write (`237.65 s`, `2.17x` slower than balanced) because the bottleneck is write quota rather than partition skew.

`beam-spark-skew-audit` simulates 5M-row daily stage execution deterministically, computes partition Gini inequality, straggler ratios (`max / p50`), and sink-wait fractions, persists partition telemetry to a SQLite ledger with SQL views (`v_stage_skew_summary`), and provides validation-before-import adapters for optional PySpark and Apache Beam runtimes.

## Core Impossibility & Headline Results

All figures below are generated deterministically (`seed=42`, `5,000,000` daily records, `64` partitions, `16` base workers) and machine-verified against [`docs/metrics.json`](docs/metrics.json) in CI (`80` tests passing, `97.09%` line coverage).

| Strategy | Workers | Wall Clock | Max/p50 Straggler | Partition Gini | Worker-Hours | Idle Workers | Diagnosed Bottleneck |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `unpartitioned_skewed` | `16` | `355.32 s` | `48.15x` | `0.4351` | `1.5792` | `85.66%` | `hot_key_skew` |
| `scale_2x_workers` | `32` | `355.32 s` | `48.15x` | `0.4351` | `3.1584` | `92.83%` | `hot_key_skew` |
| `salted_repartition` (`k=32`) | `16` | `109.41 s` | `1.26x` | `0.2207` | `0.4863` | `0.23%` | `balanced` |
| `sink_throttled_salted` (`k=32`) | `16` | `237.65 s` | `1.38x` | `0.2207` | `1.0562` | `0.22%` | `sink_throttling` |

Key verified findings:
- **Horizontal scaling fails on hot-key skew**: Doubling workers from `16` to `32` delivers zero wall-clock reduction (`355.32 s`) while increasing spend `2.00x` (`1.5792` to `3.1584` worker-hours) and driving idle worker waste to `92.83%`.
- **Salting fixes skew, not sink throttling**: Key salting cuts skewed wall-clock time by `69.21%` (`355.32 s` to `109.41 s`), yet under BigQuery/Redshift write throttling the same salted stage runs `2.17x` slower (`237.65 s`, `1.0562` worker-hours).
- **Oversalting U-curve (Experiment 2)**: Across `k = 1` to `64`, wall-clock reaches a minimum of `65.07 s` at `k = 8`, clears the `2.5x` straggler gate at `k = 32`, and degrades to `169.18 s` at `k = 64` (`104.11 s` oversalting penalty from shuffle fan-out and two-stage aggregation).
- **Root-cause attribution (Experiment 3)**: Across 24 synthetic daily runs, the stage telemetry auditor achieves `100.00%` attribution accuracy vs. `66.67%` for naive wall-clock alerting.

<p align="center">
  <img src="docs/assets/strategy_comparison.png" alt="Strategy wall-clock and worker-hour comparison" width="48%" />
  <img src="docs/assets/salt_u_curve.png" alt="Salt factor U-curve showing oversalting penalty" width="48%" />
</p>

## Architecture

<p align="center">
  <img src="docs/assets/architecture.svg" alt="beam-spark-skew-audit architecture diagram" width="100%" />
</p>

## Quickstart

```bash
# Run the 4-strategy comparative audit
PYTHONPATH=src python3 -m beam_spark_skew_audit.cli audit --compare

# Gate CI on straggler ratio, idle worker waste, and bottleneck class (exits 2 on fail, 0 on pass)
PYTHONPATH=src python3 -m beam_spark_skew_audit.cli audit --gate-strategy scale_2x_workers
PYTHONPATH=src python3 -m beam_spark_skew_audit.cli audit --gate-strategy salted_repartition

# Persist partition telemetry to SQLite and query v_stage_skew_summary
PYTHONPATH=src python3 -m beam_spark_skew_audit.cli audit --sqlite-out reports/skew.db

# Run full verification (hygiene, lint, 80 tests, anchored numbers)
make verify
```

## Experiments & ADRs

- **Experiment 1** ([`experiments/exp1_strategy_comparison.py`](experiments/exp1_strategy_comparison.py)): Unpartitioned skew vs. 2x workers vs. salted repartition vs. sink-throttled salted write.
- **Experiment 2** ([`experiments/exp2_salt_factor_sweep.py`](experiments/exp2_salt_factor_sweep.py)): Salt factor sweep (`k = 1` to `64`) quantifying the shuffle fan-out U-curve.
- **Experiment 3** ([`experiments/exp3_bottleneck_attribution.py`](experiments/exp3_bottleneck_attribution.py)): 24-run bottleneck attribution benchmark (`100.00%` vs. `66.67%`).
- **ADRs**: [001 Stage Telemetry Over Wall-Clock](docs/adr/001-stage-telemetry-over-wall-clock.md) | [002 Bounded Salt Factor U-Curve](docs/adr/002-bounded-salt-factor-u-curve.md) | [003 JVM-Free Core and Adapters](docs/adr/003-jvm-free-core-and-adapters.md).
- **Static Dashboard**: [`docs/index.html`](docs/index.html) (zero-JS, zero-CDN).

## License

MIT License. See [`LICENSE`](LICENSE).
