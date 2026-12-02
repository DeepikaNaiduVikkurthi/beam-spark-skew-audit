"""Configuration schema, JSON loader, and invariant validation for stage skew audits."""

from __future__ import annotations

import json
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any


class PolicyError(ValueError):
    """Raised when a pipeline audit policy violates an invariant."""


@dataclass(frozen=True)
class PipelineConfig:
    """5M-row daily feature pipeline geometry and resource limits."""

    daily_records: int = 5_000_000
    num_partitions: int = 64
    base_workers: int = 16
    hot_key_share: float = 0.42
    salt_factor: int = 32
    sink_quota_rows_per_sec: int = 35_000


@dataclass(frozen=True)
class GateConfig:
    """CI release gates for straggler ratio and idle worker waste."""

    max_straggler_ratio: float = 2.5
    max_idle_worker_pct: float = 35.0


@dataclass(frozen=True)
class StagePolicy:
    """Complete validated configuration for a stage skew audit."""

    seed: int = 42
    pipeline: PipelineConfig = PipelineConfig()
    gates: GateConfig = GateConfig()

    def validate(self) -> None:
        """Verify all pipeline sizing and gate bounds."""
        if self.seed < 0:
            raise PolicyError("seed must be non-negative")
        p = self.pipeline
        if p.daily_records < 10_000 or p.daily_records > 500_000_000:
            raise PolicyError("daily_records must be in [10000, 500000000]")
        if p.num_partitions < 4 or p.num_partitions > 4096:
            raise PolicyError("num_partitions must be in [4, 4096]")
        if p.base_workers < 2 or p.base_workers > 1024:
            raise PolicyError("base_workers must be in [2, 1024]")
        if not (0.0 <= p.hot_key_share <= 0.90):
            raise PolicyError("hot_key_share must be in [0.0, 0.90]")
        if p.salt_factor < 1 or p.salt_factor > p.num_partitions:
            raise PolicyError("salt_factor must be in [1, num_partitions]")
        if p.sink_quota_rows_per_sec < 1_000:
            raise PolicyError("sink_quota_rows_per_sec must be >= 1000")

        g = self.gates
        if g.max_straggler_ratio < 1.0 or g.max_straggler_ratio > 100.0:
            raise PolicyError("max_straggler_ratio must be in [1.0, 100.0]")
        if not (1.0 <= g.max_idle_worker_pct <= 95.0):
            raise PolicyError("max_idle_worker_pct must be in [1.0, 95.0]")

    def with_overrides(
        self,
        *,
        seed: int | None = None,
        hot_key_share: float | None = None,
        salt_factor: int | None = None,
        sink_quota_rows_per_sec: int | None = None,
    ) -> StagePolicy:
        """Return a validated copy with selected fields replaced."""
        new_p = replace(
            self.pipeline,
            hot_key_share=(
                hot_key_share if hot_key_share is not None else self.pipeline.hot_key_share
            ),
            salt_factor=salt_factor if salt_factor is not None else self.pipeline.salt_factor,
            sink_quota_rows_per_sec=(
                sink_quota_rows_per_sec
                if sink_quota_rows_per_sec is not None
                else self.pipeline.sink_quota_rows_per_sec
            ),
        )
        updated = replace(
            self,
            seed=seed if seed is not None else self.seed,
            pipeline=new_p,
        )
        updated.validate()
        return updated


def _require_dict(raw: dict[str, Any], key: str) -> dict[str, Any]:
    val = raw.get(key, {})
    if not isinstance(val, dict):
        raise PolicyError(f"policy section '{key}' must be a JSON object")
    return val


def load_policy(path: str | Path) -> StagePolicy:
    """Load and validate a StagePolicy from JSON."""
    p = Path(path)
    if not p.is_file():
        raise PolicyError(f"policy file not found: {p}")
    try:
        raw = json.loads(p.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise PolicyError(f"invalid JSON in policy file: {exc}") from exc
    if not isinstance(raw, dict):
        raise PolicyError("policy root must be a JSON object")

    try:
        pipe_raw = _require_dict(raw, "pipeline")
        gate_raw = _require_dict(raw, "gates")
        policy = StagePolicy(
            seed=int(raw.get("seed", 42)),
            pipeline=PipelineConfig(
                daily_records=int(pipe_raw.get("daily_records", 5_000_000)),
                num_partitions=int(pipe_raw.get("num_partitions", 64)),
                base_workers=int(pipe_raw.get("base_workers", 16)),
                hot_key_share=float(pipe_raw.get("hot_key_share", 0.42)),
                salt_factor=int(pipe_raw.get("salt_factor", 32)),
                sink_quota_rows_per_sec=int(pipe_raw.get("sink_quota_rows_per_sec", 35_000)),
            ),
            gates=GateConfig(
                max_straggler_ratio=float(gate_raw.get("max_straggler_ratio", 2.5)),
                max_idle_worker_pct=float(gate_raw.get("max_idle_worker_pct", 35.0)),
            ),
        )
    except (TypeError, ValueError) as exc:
        raise PolicyError(f"invalid policy field value: {exc}") from exc

    policy.validate()
    return policy
