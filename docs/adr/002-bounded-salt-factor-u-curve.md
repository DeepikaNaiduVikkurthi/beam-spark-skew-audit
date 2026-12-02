# ADR-002: Bounded Salt Factor Selection to Avoid Shuffle Fan-Out U-Curve

- **Status**: Accepted
- **Date**: 2026-12-02

## Context
Key salting breaks single-partition bottlenecks, yet unbounded salting introduces shuffle fan-out and two-stage re-aggregation latency. Across our 5M-row sweep (`k = 1` to `64`), wall-clock time drops from `355.32 s` (`k = 1`) to a minimum of `65.07 s` (`k = 8`), clears the `2.5x` straggler gate at `k = 32` (`109.41 s`, `1.26x`), and then climbs back to `169.18 s` at `k = 64` (`+104.11 s` oversalting penalty).

## Decision
Constrain `salt_factor` to `[1, num_partitions]` in `StagePolicy` and require sweeping `salt_factor` against both straggler ratio and shuffle fan-out GB before locking a production pipeline parameter.

## Consequences
- **Positive**: Prevents teams from blindly setting `salt_factor = num_partitions` and silently paying extra shuffle and worker-hour overhead.
- **Negative**: Optimal `salt_factor` depends on `hot_key_share` and worker count, requiring periodic re-sweeps when upstream key skew shifts.
