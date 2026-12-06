"""Contracts for point-in-time leakage prevention and empty-bucket safety."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from charging_rec_feats.station_schema_evolver.contracts import BridgedSwapRecord


@dataclass(frozen=True)
class FencePolicyConfig:
    """Configuration governing point-in-time cutoff and empty-bucket handling."""

    allow_boundary_equal: bool = False
    require_label_available_before_decision: bool = True
    max_allowed_clock_skew_sec: int = 0
    empty_bucket_default_wait_sec: float = 180.0
    empty_bucket_default_bays: float = 4.0

    @classmethod
    def from_policy(cls, policy: dict[str, Any] | None) -> "FencePolicyConfig":
        section = (policy or {}).get("leakage_fence", {})
        return cls(
            allow_boundary_equal=bool(section.get("allow_boundary_equal", False)),
            require_label_available_before_decision=bool(
                section.get("require_label_available_before_decision", True)
            ),
            max_allowed_clock_skew_sec=int(section.get("max_allowed_clock_skew_sec", 0)),
            empty_bucket_default_wait_sec=float(section.get("empty_bucket_default_wait_sec", 180.0)),
            empty_bucket_default_bays=float(section.get("empty_bucket_default_bays", 4.0)),
        )


@dataclass(frozen=True)
class LeakageViolation:
    """Audit record describing a blocked future or late-labeled swap event."""

    event_id: str
    station_id: str
    event_ts: int
    label_available_ts: int
    decision_ts: int
    reason: str
    future_delta_sec: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "station_id": self.station_id,
            "event_ts": self.event_ts,
            "label_available_ts": self.label_available_ts,
            "decision_ts": self.decision_ts,
            "reason": self.reason,
            "future_delta_sec": self.future_delta_sec,
        }


@dataclass(frozen=True)
class FencedStationSlice:
    """Point-in-time validated events for a single station over [window_start, decision_ts)."""

    station_id: str
    zone_id: str
    window_start: int
    decision_ts: int
    schema_generation: int
    param_digest: str
    admitted_events: tuple[BridgedSwapRecord, ...]
    violations: tuple[LeakageViolation, ...]
    dropped_stale_count: int
    bucket_empty: bool
    safe_empty_defaults: dict[str, float] = field(default_factory=dict)

    @property
    def admitted_count(self) -> int:
        return len(self.admitted_events)

    @property
    def leaked_blocked_count(self) -> int:
        return len(self.violations)

    def to_dict(self) -> dict[str, Any]:
        return {
            "station_id": self.station_id,
            "zone_id": self.zone_id,
            "window_start": self.window_start,
            "decision_ts": self.decision_ts,
            "schema_generation": self.schema_generation,
            "param_digest": self.param_digest,
            "admitted_count": self.admitted_count,
            "leaked_blocked_count": self.leaked_blocked_count,
            "dropped_stale_count": self.dropped_stale_count,
            "bucket_empty": self.bucket_empty,
            "safe_empty_defaults": dict(self.safe_empty_defaults),
            "violations": [v.to_dict() for v in self.violations],
        }


@dataclass(frozen=True)
class FenceBatchReport:
    """Aggregated leakage fence report across a batch of stations."""

    request_ts: int
    window_start: int
    window_end: int
    schema_generation: int
    param_digest: str
    slices_by_station: dict[str, FencedStationSlice]
    total_admitted: int
    total_leaked_blocked: int
    total_stale_dropped: int
    empty_station_ids: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_ts": self.request_ts,
            "window_start": self.window_start,
            "window_end": self.window_end,
            "schema_generation": self.schema_generation,
            "param_digest": self.param_digest,
            "total_admitted": self.total_admitted,
            "total_leaked_blocked": self.total_leaked_blocked,
            "total_stale_dropped": self.total_stale_dropped,
            "empty_station_ids": list(self.empty_station_ids),
            "stations": {
                sid: slc.to_dict() for sid, slc in sorted(self.slices_by_station.items())
            },
        }
