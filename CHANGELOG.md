# Changelog

All notable changes to `beam-spark-skew-audit` are documented in this file.

## [1.0.0] - 2026-12-02
- Added 3 Architecture Decision Records (`docs/adr/001` through `003`).
- Added visual evidence pipeline (`docs/assets/hero.svg`, `docs/assets/architecture.svg`, `docs/assets/strategy_comparison.png`, `docs/assets/salt_u_curve.png`, `assets/social-preview.png`) and zero-JS static dashboard (`docs/index.html`).
- Verified all 24 anchored receipts in `README.md` against `docs/metrics.json`.

## [0.3.0] - 2026-12-02
- Added metrics collector (`tools/collect_metrics.py`), anchored numbers checker (`tools/check_numbers.py`), and GitHub Actions CI matrix (Python 3.11 and 3.12).

## [0.2.0] - 2026-12-02
- Added 3 deterministic skew experiments (`exp1_strategy_comparison`, `exp2_salt_factor_sweep`, `exp3_bottleneck_attribution`) and committed JSON results.

## [0.1.0] - 2026-12-02
- Initial release: deterministic 5M-row Beam/Spark stage simulator, Gini & straggler-ratio bottleneck auditor, SQLite telemetry views, validation-before-import PySpark/Beam adapters, CLI, and 80 tests.
