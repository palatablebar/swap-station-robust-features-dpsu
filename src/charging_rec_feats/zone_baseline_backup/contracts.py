"""Contracts for multi-tier cold-start and offline swap station fallback."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

TIER_REALTIME = "L0_REALTIME"
TIER_PARTIAL_REALTIME = "L0_PARTIAL_CONFIDENCE"
TIER_STATION_RECENT = "L1_STATION_RECENT"
TIER_ZONE_TIMESLOT = "L2_ZONE_TIMESLOT"
TIER_ZONE_ALLDAY = "L3_ZONE_ALLDAY"
TIER_CITY_CONSERVATIVE = "L4_CITY_CONSERVATIVE"

DEFAULT_TIER_CONFIDENCE: dict[str, float] = {
    TIER_REALTIME: 1.0,
    TIER_PARTIAL_REALTIME: 0.8,
    TIER_STATION_RECENT: 0.85,
    TIER_ZONE_TIMESLOT: 0.72,
    TIER_ZONE_ALLDAY: 0.55,
    TIER_CITY_CONSERVATIVE: 0.35,
}

DEFAULT_CITY_BASELINE: dict[str, float] = {
    "full_charged_bays": 5.0,
    "queue_length": 3.0,
    "queue_wait_sec": 270.0,
    "swap_cycle_sec": 240.0,
    "pack_soh_ratio": 0.91,
    "grid_load_kw": 320.0,
}


@dataclass(frozen=True)
class FallbackPolicyConfig:
    """Policy parameters controlling station fallback trigger and confidence decay."""

    stale_heartbeat_sec: int = 600
    min_station_events: int = 1
    confidence_by_tier: dict[str, float] = field(default_factory=lambda: dict(DEFAULT_TIER_CONFIDENCE))
    city_conservative_defaults: dict[str, float] = field(
        default_factory=lambda: dict(DEFAULT_CITY_BASELINE)
    )

    @classmethod
    def from_policy(cls, policy: dict[str, Any] | None) -> "FallbackPolicyConfig":
        section = (policy or {}).get("zone_fallback", {})
        conf = dict(DEFAULT_TIER_CONFIDENCE)
        for key, val in (section.get("confidence_by_tier") or {}).items():
            conf[str(key)] = float(val)
        city_defaults = dict(DEFAULT_CITY_BASELINE)
        for key, val in (section.get("city_conservative_defaults") or {}).items():
            city_defaults[str(key)] = float(val)
        return cls(
            stale_heartbeat_sec=int(section.get("stale_heartbeat_sec", 600)),
            min_station_events=int(section.get("min_station_events", 1)),
            confidence_by_tier=conf,
            city_conservative_defaults=city_defaults,
        )


@dataclass(frozen=True)
class ZoneBaselineProfile:
    """Historical swap queue baseline for a zone + hour slot or zone all-day scope."""

    zone_id: str
    hour_slot: int | None
    day_type: str
    sample_stations: int
    metrics: dict[str, float]

    def to_dict(self) -> dict[str, Any]:
        return {
            "zone_id": self.zone_id,
            "hour_slot": self.hour_slot,
            "day_type": self.day_type,
            "sample_stations": self.sample_stations,
            "metrics": dict(self.metrics),
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "ZoneBaselineProfile":
        raw_hour = payload.get("hour_slot")
        return cls(
            zone_id=str(payload["zone_id"]),
            hour_slot=None if raw_hour is None else int(raw_hour),
            day_type=str(payload.get("day_type", "weekday")),
            sample_stations=int(payload.get("sample_stations", 1)),
            metrics={str(k): float(v) for k, v in (payload.get("metrics") or {}).items()},
        )


@dataclass(frozen=True)
class StationHealthContext:
    """Operational status metadata for a swap station at recommendation time."""

    station_id: str
    zone_id: str
    is_new_station: bool = False
    is_offline: bool = False
    last_heartbeat_ts: int | None = None
    recent_healthy_metrics: dict[str, float] | None = None


@dataclass(frozen=True)
class ResolvedStationFeature:
    """Final serving-ready swap station feature bundle after fallback resolution."""

    station_id: str
    zone_id: str
    window_start: int
    window_end: int
    schema_generation: int
    param_digest: str
    serving_tier: str
    used_fallback: bool
    fallback_reasons: tuple[str, ...]
    confidence: float
    effective_metrics: dict[str, float]
    normalized_features: dict[str, float]
    recommendation_score: float
    baseline_source_tag: str
    # Canonical fields that were never observed in the window (preserved mask, never
    # zero-overwritten). ``field_provenance`` records where each effective metric came
    # from so recovered values stay traceable and the original missing state is restorable.
    missing_fields: tuple[str, ...] = ()
    field_provenance: dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "station_id": self.station_id,
            "zone_id": self.zone_id,
            "window_start": self.window_start,
            "window_end": self.window_end,
            "schema_generation": self.schema_generation,
            "param_digest": self.param_digest,
            "serving_tier": self.serving_tier,
            "used_fallback": self.used_fallback,
            "fallback_reasons": list(self.fallback_reasons),
            "confidence": self.confidence,
            "effective_metrics": dict(self.effective_metrics),
            "normalized_features": dict(self.normalized_features),
            "recommendation_score": self.recommendation_score,
            "baseline_source_tag": self.baseline_source_tag,
            "missing_fields": list(self.missing_fields),
            "field_provenance": dict(self.field_provenance),
        }
