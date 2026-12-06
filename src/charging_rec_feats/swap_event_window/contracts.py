"""Contracts for half-open swap event window aggregation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class WindowSpec:
    """Half-open aggregation window [start_ts, end_ts) specification."""

    start_ts: int
    end_ts: int
    dedup_by_event_id: bool = True

    def __post_init__(self) -> None:
        if self.start_ts >= self.end_ts:
            raise ValueError(
                f"Half-open window requires start_ts < end_ts, got [{self.start_ts}, {self.end_ts})."
            )

    @property
    def duration_sec(self) -> int:
        return self.end_ts - self.start_ts

    def contains(self, ts: int) -> bool:
        """Return True iff ts falls inside the strict half-open interval [start_ts, end_ts)."""
        return self.start_ts <= ts < self.end_ts

    def to_dict(self) -> dict[str, Any]:
        return {
            "start_ts": self.start_ts,
            "end_ts": self.end_ts,
            "duration_sec": self.duration_sec,
            "dedup_by_event_id": self.dedup_by_event_id,
        }


@dataclass(frozen=True)
class StationWindowFeatures:
    """Deterministic per-station swap queue feature vector for a single half-open window."""

    station_id: str
    zone_id: str
    window_start: int
    window_end: int
    schema_generation: int
    param_digest: str
    event_count: int
    dedup_dropped_count: int
    leaked_blocked_count: int
    bucket_empty: bool
    latest_event_ts: int | None
    canonical_features: dict[str, float]
    auxiliary_stats: dict[str, float] = field(default_factory=dict)
    bridged_event_count: int = 0
    feature_fingerprint: str = ""
    # Per-canonical-field count of admitted readings that actually reported the field.
    # A zero count (or membership in ``missing_fields``) means the field was never
    # observed in the window: it must stay marked missing instead of being overwritten
    # by a synthetic zero that downstream scoring could mistake for a real reading.
    field_observed_counts: dict[str, int] = field(default_factory=dict)
    missing_fields: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "station_id": self.station_id,
            "zone_id": self.zone_id,
            "window_start": self.window_start,
            "window_end": self.window_end,
            "schema_generation": self.schema_generation,
            "param_digest": self.param_digest,
            "event_count": self.event_count,
            "dedup_dropped_count": self.dedup_dropped_count,
            "leaked_blocked_count": self.leaked_blocked_count,
            "bucket_empty": self.bucket_empty,
            "latest_event_ts": self.latest_event_ts,
            "canonical_features": dict(self.canonical_features),
            "auxiliary_stats": dict(self.auxiliary_stats),
            "bridged_event_count": self.bridged_event_count,
            "feature_fingerprint": self.feature_fingerprint,
            "field_observed_counts": dict(self.field_observed_counts),
            "missing_fields": list(self.missing_fields),
        }


@dataclass(frozen=True)
class WindowBatchResult:
    """Batch aggregation output preserving per-station isolation and determinism."""

    window: WindowSpec
    schema_generation: int
    param_digest: str
    station_features: dict[str, StationWindowFeatures]
    total_events_admitted: int
    total_dedup_dropped: int
    total_leaked_blocked: int
    empty_stations: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "window": self.window.to_dict(),
            "schema_generation": self.schema_generation,
            "param_digest": self.param_digest,
            "total_events_admitted": self.total_events_admitted,
            "total_dedup_dropped": self.total_dedup_dropped,
            "total_leaked_blocked": self.total_leaked_blocked,
            "empty_stations": list(self.empty_stations),
            "stations": {
                sid: feat.to_dict() for sid, feat in sorted(self.station_features.items())
            },
        }
