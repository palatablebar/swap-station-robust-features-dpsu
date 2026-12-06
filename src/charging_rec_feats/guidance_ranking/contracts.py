"""Contracts for the swap-station guidance ranking layer (M8).

The ranking layer is the single place where the entry-adjudicated anomaly policy,
missing-field mask recovery, queue trend and bay pressure are combined into the
final recommendation order. It only depends on the public contracts of M1/M4/M5.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from typing import Any, Mapping

from charging_rec_feats.core.swap_wal_db import canonical_json_digest
from charging_rec_feats.battery_norm_encoder.contracts import EncodedStationFeatures
from charging_rec_feats.zone_baseline_backup.contracts import ResolvedStationFeature

# Canonical metric order mirrors configs/swap_feature_policy.json ->
# schema_evolution.canonical_fields and M1 CANONICAL_FEATURE_ORDER.
GUIDANCE_CANONICAL_FIELDS: tuple[str, ...] = (
    "full_charged_bays",
    "queue_length",
    "queue_wait_sec",
    "swap_cycle_sec",
    "pack_soh_ratio",
    "grid_load_kw",
)

#: Whole-station fallback strategy (status quo ante): any telemetry anomaly routes
#: the station through the M5 four-tier baseline cascade with tier confidence.
ANOMALY_MODE_STATION_FALLBACK = "station_fallback"
#: Resilient strategy: quarantine the isolated bad reading/field, keep the remaining
#: healthy live indicators, and continue ranking at a strictly reduced confidence.
ANOMALY_MODE_PARTIAL_CONFIDENCE = "partial_confidence"

ANOMALY_MODES: tuple[str, ...] = (
    ANOMALY_MODE_STATION_FALLBACK,
    ANOMALY_MODE_PARTIAL_CONFIDENCE,
)

MODE_NONE = "none"
MODE_STATION_FALLBACK = ANOMALY_MODE_STATION_FALLBACK
MODE_PARTIAL_CONFIDENCE = ANOMALY_MODE_PARTIAL_CONFIDENCE

#: Accepted spellings for the entry knob (CLI flag / payload key / policy section).
MODE_ALIASES: dict[str, str] = {
    # station_fallback
    "station_fallback": ANOMALY_MODE_STATION_FALLBACK,
    "station-fallback": ANOMALY_MODE_STATION_FALLBACK,
    "whole_station_fallback": ANOMALY_MODE_STATION_FALLBACK,
    "whole-station-fallback": ANOMALY_MODE_STATION_FALLBACK,
    "whole_station": ANOMALY_MODE_STATION_FALLBACK,
    "fallback": ANOMALY_MODE_STATION_FALLBACK,
    "full_fallback": ANOMALY_MODE_STATION_FALLBACK,
    "cascade": ANOMALY_MODE_STATION_FALLBACK,
    "default": ANOMALY_MODE_STATION_FALLBACK,
    # partial_confidence
    "partial_confidence": ANOMALY_MODE_PARTIAL_CONFIDENCE,
    "partial-confidence": ANOMALY_MODE_PARTIAL_CONFIDENCE,
    "partial": ANOMALY_MODE_PARTIAL_CONFIDENCE,
    "partial_mode": ANOMALY_MODE_PARTIAL_CONFIDENCE,
    "keep_healthy": ANOMALY_MODE_PARTIAL_CONFIDENCE,
    "keep_remaining": ANOMALY_MODE_PARTIAL_CONFIDENCE,
    "resilient": ANOMALY_MODE_PARTIAL_CONFIDENCE,
    "resilient_ranking": ANOMALY_MODE_PARTIAL_CONFIDENCE,
    "lower_confidence": ANOMALY_MODE_PARTIAL_CONFIDENCE,
    "confidence_decay": ANOMALY_MODE_PARTIAL_CONFIDENCE,
    "degraded_confidence": ANOMALY_MODE_PARTIAL_CONFIDENCE,
}


def normalize_anomaly_mode(value: Any, default: str = ANOMALY_MODE_STATION_FALLBACK) -> str:
    """Normalize any accepted entry spelling to a canonical anomaly mode."""
    if value is None or value == "":
        return default
    if not isinstance(value, str):
        raise ValueError(f"anomaly_mode must be a string, got {type(value).__name__}")
    key = value.strip().lower().replace(" ", "_")
    if key in MODE_ALIASES:
        return MODE_ALIASES[key]
    # Also accept hyphenated canonical forms after the space->underscore pass.
    hyphen = value.strip().lower()
    if hyphen in MODE_ALIASES:
        return MODE_ALIASES[hyphen]
    raise ValueError(
        f"unknown anomaly_mode={value!r}; expected one of {list(ANOMALY_MODES)} "
        f"(aliases: {sorted(set(MODE_ALIASES))})"
    )


@dataclass(frozen=True)
class GuidanceRankingConfig:
    """Entry-adjudicated ranking policy: anomaly strategy plus score sensitivities."""

    anomaly_mode: str = ANOMALY_MODE_STATION_FALLBACK
    partial_confidence: float = 0.8
    partial_confidence_floor: float = 0.6
    confidence_penalty_per_anomaly_field: float = 0.05
    max_isolated_anomaly_readings: int = 1
    min_healthy_fields_for_partial: int = 1
    quarantine_reading_level: bool = True
    trend_full_scale_cars: float = 6.0
    trend_logit_coef: float = 0.12
    pressure_tolerance: float = 0.15
    pressure_logit_coef: float = 0.9
    cycle_logit_coef: float = 0.0012
    rank_guard: str = "confidence_cap"
    require_anomaly_below_full_confidence: bool = True

    @classmethod
    def from_policy(cls, policy: Mapping[str, Any] | None) -> "GuidanceRankingConfig":
        section = (policy or {}).get("guidance_ranking", {}) or {}
        if not isinstance(section, Mapping):
            raise ValueError("policy.guidance_ranking must be a JSON object")
        return cls.from_overrides(section)

    @classmethod
    def from_overrides(cls, overrides: Mapping[str, Any] | None) -> "GuidanceRankingConfig":
        """Build a config from a partial dict, ignoring unknown keys defensively."""
        base = cls()
        if not overrides:
            return base
        known = {f.name for f in cls.__dataclass_fields__.values()}  # type: ignore[attr-defined]
        values: dict[str, Any] = {}
        for key, value in overrides.items():
            if key not in known or value is None:
                continue
            if key == "anomaly_mode":
                value = normalize_anomaly_mode(value, default=base.anomaly_mode)
            values[key] = value
        return replace(base, **values) if values else base

    def with_overrides(self, overrides: Mapping[str, Any] | None) -> "GuidanceRankingConfig":
        if not overrides:
            return self
        merged = dict(self.to_dict())
        merged.update({k: v for k, v in overrides.items() if v is not None})
        return GuidanceRankingConfig.from_overrides(merged)

    def partial_confidence_for(self, anomaly_field_count: int) -> float:
        """Reduced confidence for a partially-ranked isolated-anomaly station."""
        penalty = self.confidence_penalty_per_anomaly_field * max(0, int(anomaly_field_count))
        return round(
            max(
                float(self.partial_confidence_floor),
                min(float(self.partial_confidence), float(self.partial_confidence) - penalty),
            ),
            6,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "anomaly_mode": self.anomaly_mode,
            "partial_confidence": self.partial_confidence,
            "partial_confidence_floor": self.partial_confidence_floor,
            "confidence_penalty_per_anomaly_field": self.confidence_penalty_per_anomaly_field,
            "max_isolated_anomaly_readings": self.max_isolated_anomaly_readings,
            "min_healthy_fields_for_partial": self.min_healthy_fields_for_partial,
            "quarantine_reading_level": self.quarantine_reading_level,
            "trend_full_scale_cars": self.trend_full_scale_cars,
            "trend_logit_coef": self.trend_logit_coef,
            "pressure_tolerance": self.pressure_tolerance,
            "pressure_logit_coef": self.pressure_logit_coef,
            "cycle_logit_coef": self.cycle_logit_coef,
            "rank_guard": self.rank_guard,
            "require_anomaly_below_full_confidence": self.require_anomaly_below_full_confidence,
        }

    def digest(self, length: int = 12) -> str:
        """Deterministic digest binding the cache key to the adjudicated ranking policy."""
        return canonical_json_digest(self.to_dict(), length=length)


@dataclass(frozen=True)
class FieldAnomaly:
    """A single anomalous field observation inside one in-window reading."""

    event_id: str
    event_ts: int
    field_name: str
    raw_value: str
    reason: str
    threshold_info: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "event_ts": self.event_ts,
            "field_name": self.field_name,
            "raw_value": self.raw_value,
            "reason": self.reason,
            "threshold_info": self.threshold_info,
        }


@dataclass(frozen=True)
class ReadingQualityReport:
    """Reading-level quality scan result with quarantined healthy-only aggregates."""

    station_id: str
    scanned_reading_count: int
    anomalies: tuple[FieldAnomaly, ...]
    anomalous_reading_ids: tuple[str, ...]
    healthy_reading_count: int
    healthy_field_means: dict[str, float] = field(default_factory=dict)
    healthy_field_counts: dict[str, int] = field(default_factory=dict)
    healthy_queue_trend: float = 0.0
    healthy_bay_pressure: float = 0.0

    @property
    def detected(self) -> bool:
        return bool(self.anomalies)

    @property
    def anomalous_reading_count(self) -> int:
        return len(self.anomalous_reading_ids)

    @property
    def anomaly_fields(self) -> tuple[str, ...]:
        return tuple(sorted({a.field_name for a in self.anomalies}))

    def is_isolated(self, max_readings: int) -> bool:
        """True when the station has at most ``max_readings`` distinct bad readings."""
        return 0 < self.anomalous_reading_count <= max(1, int(max_readings))

    def has_healthy_field_evidence(self, min_fields: int) -> bool:
        return len(self.healthy_field_means) >= max(1, int(min_fields))

    def to_dict(self) -> dict[str, Any]:
        return {
            "station_id": self.station_id,
            "scanned_reading_count": self.scanned_reading_count,
            "detected": self.detected,
            "anomalous_reading_count": self.anomalous_reading_count,
            "anomalous_reading_ids": list(self.anomalous_reading_ids),
            "anomaly_fields": list(self.anomaly_fields),
            "healthy_reading_count": self.healthy_reading_count,
            "healthy_field_means": dict(self.healthy_field_means),
            "healthy_field_counts": dict(self.healthy_field_counts),
            "healthy_queue_trend": self.healthy_queue_trend,
            "healthy_bay_pressure": self.healthy_bay_pressure,
            "anomalies": [item.to_dict() for item in self.anomalies],
        }


@dataclass(frozen=True)
class RankedRecommendation:
    """One station in the final guidance order with visible ranking evidence."""

    station_id: str
    rank: int
    guidance_score: float
    queue_trend: float
    bay_pressure_index: float
    ranking_factors: dict[str, float]
    resolved: ResolvedStationFeature
    anomaly_handling: str = MODE_NONE
    rank_guard: dict[str, Any] = field(default_factory=dict)
    quality: ReadingQualityReport | None = None
    encoded: EncodedStationFeatures | None = None
    field_observed_counts: dict[str, int] = field(default_factory=dict)

    def anomaly_block(self) -> dict[str, Any]:
        quality = self.quality
        m4_alerts = list(self.encoded.ood_alerts) if self.encoded is not None else []
        return {
            "detected": self.anomaly_handling != MODE_NONE,
            "handling": self.anomaly_handling,
            "anomalous_reading_count": quality.anomalous_reading_count if quality is not None else 0,
            "anomalous_reading_ids": list(quality.anomalous_reading_ids) if quality is not None else [],
            "anomaly_fields": (
                list(quality.anomaly_fields)
                if quality is not None and quality.anomaly_fields
                else sorted({alert.feature_name for alert in m4_alerts})
            ),
            "reading_anomalies": [item.to_dict() for item in quality.anomalies] if quality is not None else [],
            "m4_ood_rejected": bool(self.encoded.ood_rejected) if self.encoded is not None else False,
            "m4_ood_alerts": [alert.to_dict() for alert in m4_alerts],
            "quarantined": self.anomaly_handling == MODE_PARTIAL_CONFIDENCE,
        }

    def to_dict(self) -> dict[str, Any]:
        payload = self.resolved.to_dict()
        # The emitted recommendation_score is the authoritative final guidance score
        # that defines the returned order (trend/pressure/confidence/guard included).
        # The M5 tier serving score is preserved separately for provenance/audit.
        serving_score = payload.get("recommendation_score")
        payload["base_recommendation_score"] = serving_score
        payload["serving_recommendation_score"] = serving_score
        payload.update(
            {
                "rank": self.rank,
                "recommendation_score": self.guidance_score,
                "guidance_score": self.guidance_score,
                "rank_score": self.guidance_score,
                # Visible queue trend (signed cars, first -> last in window) and bay
                # pressure (mean queue / max(1, mean charged bays)) that drive order.
                "queue_length_trend": round(float(self.queue_trend), 6),
                "queue_trend": round(float(self.queue_trend), 6),
                "bay_pressure_index": round(float(self.bay_pressure_index), 6),
                "bay_pressure": round(float(self.bay_pressure_index), 6),
                "ranking_factors": {k: round(float(v), 6) for k, v in sorted(self.ranking_factors.items())},
                "anomalous": self.anomaly_handling != MODE_NONE,
                "anomaly_handling": self.anomaly_handling,
                "anomaly": self.anomaly_block(),
                "rank_guard": dict(self.rank_guard),
                "reading_quality": self.quality.to_dict() if self.quality is not None else None,
                "field_observed_counts": dict(self.field_observed_counts),
            }
        )
        return payload


@dataclass(frozen=True)
class GuidanceRankingBatch:
    """Ordered ranking result plus the adjudicated policy report."""

    views: tuple[RankedRecommendation, ...]
    config: GuidanceRankingConfig
    guard_actions: tuple[str, ...] = ()

    def order_ids(self) -> list[str]:
        return [view.station_id for view in self.views]

    def to_dict(self) -> dict[str, Any]:
        return {
            "policy": self.config.to_dict(),
            "anomaly_mode": self.config.anomaly_mode,
            "order": self.order_ids(),
            "ranks": [
                {
                    "rank": view.rank,
                    "station_id": view.station_id,
                    "guidance_score": view.guidance_score,
                    "confidence": view.resolved.confidence,
                    "serving_tier": view.resolved.serving_tier,
                    "anomaly_handling": view.anomaly_handling,
                }
                for view in self.views
            ],
            "anomalous_station_ids": [
                view.station_id for view in self.views if view.anomaly_handling != MODE_NONE
            ],
            "guard_actions": list(self.guard_actions),
        }


__all__ = [
    "ANOMALY_MODE_PARTIAL_CONFIDENCE",
    "ANOMALY_MODE_STATION_FALLBACK",
    "ANOMALY_MODES",
    "GUIDANCE_CANONICAL_FIELDS",
    "GuidanceRankingBatch",
    "GuidanceRankingConfig",
    "FieldAnomaly",
    "MODE_ALIASES",
    "MODE_NONE",
    "MODE_PARTIAL_CONFIDENCE",
    "MODE_STATION_FALLBACK",
    "RankedRecommendation",
    "ReadingQualityReport",
    "normalize_anomaly_mode",
]
