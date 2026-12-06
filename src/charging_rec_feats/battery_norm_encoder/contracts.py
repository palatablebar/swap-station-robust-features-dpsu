"""Contracts for Welford standardization and out-of-distribution queue alerts."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

DEFAULT_PHYSICAL_BOUNDS: dict[str, tuple[float, float]] = {
    "full_charged_bays": (0.0, 48.0),
    "queue_length": (0.0, 120.0),
    "queue_wait_sec": (0.0, 7200.0),
    "swap_cycle_sec": (60.0, 1800.0),
    "pack_soh_ratio": (0.5, 1.0),
    "grid_load_kw": (0.0, 2500.0),
}


@dataclass(frozen=True)
class NormEncoderConfig:
    """Normalization safeguards and OOD rejection thresholds."""

    min_variance_floor: float = 1e-9
    min_samples_for_std: int = 2
    ood_z_threshold: float = 5.0
    z_clamp_min: float = -6.0
    z_clamp_max: float = 6.0
    physical_bounds: dict[str, tuple[float, float]] = field(
        default_factory=lambda: dict(DEFAULT_PHYSICAL_BOUNDS)
    )

    @classmethod
    def from_policy(cls, policy: dict[str, Any] | None) -> "NormEncoderConfig":
        section = (policy or {}).get("normalization", {})
        raw_bounds = section.get("physical_bounds", DEFAULT_PHYSICAL_BOUNDS)
        parsed_bounds: dict[str, tuple[float, float]] = {}
        for key, pair in raw_bounds.items():
            parsed_bounds[str(key)] = (float(pair[0]), float(pair[1]))
        clamp = section.get("z_clamp_range", [-6.0, 6.0])
        return cls(
            min_variance_floor=float(section.get("min_variance_floor", 1e-9)),
            min_samples_for_std=int(section.get("min_samples_for_std", 2)),
            ood_z_threshold=float(section.get("ood_z_threshold", 5.0)),
            z_clamp_min=float(clamp[0]),
            z_clamp_max=float(clamp[1]),
            physical_bounds=parsed_bounds,
        )


@dataclass(frozen=True)
class WelfordMetricState:
    """Immutable snapshot of Welford online running statistics for one feature."""

    feature_name: str
    count: int
    mean: float
    m2: float
    variance: float
    std: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "feature_name": self.feature_name,
            "count": self.count,
            "mean": round(self.mean, 6),
            "variance": round(self.variance, 8),
            "std": round(self.std, 6),
        }


@dataclass(frozen=True)
class OodAlert:
    """Alert emitted when a station metric violates physical bounds or statistical OOD limits."""

    station_id: str
    feature_name: str
    raw_value: str
    z_score: float | None
    reason: str
    threshold_info: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "station_id": self.station_id,
            "feature_name": self.feature_name,
            "raw_value": self.raw_value,
            "z_score": self.z_score,
            "reason": self.reason,
            "threshold_info": self.threshold_info,
        }


@dataclass(frozen=True)
class EncodedStationFeatures:
    """Standardized station feature vector with zero-variance and OOD diagnostics."""

    station_id: str
    zone_id: str
    schema_generation: int
    param_digest: str
    raw_features: dict[str, float]
    normalized_features: dict[str, float]
    zero_variance_guarded_fields: tuple[str, ...]
    ood_rejected: bool
    ood_alerts: tuple[OodAlert, ...]
    readiness_score: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "station_id": self.station_id,
            "zone_id": self.zone_id,
            "schema_generation": self.schema_generation,
            "param_digest": self.param_digest,
            "raw_features": {
                k: (str(v) if v != v or v in (float("inf"), float("-inf")) else round(v, 6))
                for k, v in self.raw_features.items()
            },
            "normalized_features": dict(self.normalized_features),
            "zero_variance_guarded_fields": list(self.zero_variance_guarded_fields),
            "ood_rejected": self.ood_rejected,
            "ood_alerts": [alert.to_dict() for alert in self.ood_alerts],
            "readiness_score": self.readiness_score,
        }
