"""Contracts for generation-aware edge feature cache validation and invalidation."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

DECISION_HIT = "HIT"
DECISION_MISS_ABSENT = "MISS_ABSENT"
DECISION_MISS_EXPIRED = "MISS_EXPIRED"
DECISION_MISS_STALE_GENERATION = "MISS_STALE_GENERATION"
DECISION_MISS_PARAM_DRIFT = "MISS_PARAM_DRIFT"


@dataclass(frozen=True)
class CacheGateConfig:
    """Configuration for edge feature cache TTL, capacity, and strict generation fencing."""

    default_ttl_sec: int = 180
    max_entries: int = 2048
    reject_stale_generation: bool = True

    @classmethod
    def from_policy(cls, policy: dict[str, Any] | None) -> "CacheGateConfig":
        section = (policy or {}).get("edge_cache", {})
        return cls(
            default_ttl_sec=int(section.get("default_ttl_sec", 180)),
            max_entries=int(section.get("max_entries", 2048)),
            reject_stale_generation=bool(section.get("reject_stale_generation", True)),
        )


@dataclass(frozen=True)
class CacheKeySpec:
    """Versioned composite key binding station, window, schema generation, and param digest."""

    station_id: str
    window_start: int
    window_end: int
    schema_generation: int
    param_digest: str
    policy_hash: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "station_id": self.station_id,
            "window_start": self.window_start,
            "window_end": self.window_end,
            "schema_generation": self.schema_generation,
            "param_digest": self.param_digest,
            "policy_hash": self.policy_hash,
        }


@dataclass(frozen=True)
class CacheLookupDecision:
    """Structured result of checking the edge feature cache gatekeeper."""

    cache_key: str
    station_id: str
    decision: str
    should_recompute: bool
    active_generation: int
    active_param_digest: str
    matched_generation: int | None = None
    invalidated_stale_count: int = 0
    cached_payload: dict[str, Any] | None = None

    @property
    def is_hit(self) -> bool:
        return self.decision == DECISION_HIT and not self.should_recompute

    def to_dict(self) -> dict[str, Any]:
        return {
            "cache_key": self.cache_key,
            "station_id": self.station_id,
            "decision": self.decision,
            "should_recompute": self.should_recompute,
            "active_generation": self.active_generation,
            "active_param_digest": self.active_param_digest,
            "matched_generation": self.matched_generation,
            "invalidated_stale_count": self.invalidated_stale_count,
            "has_payload": self.cached_payload is not None,
        }


@dataclass(frozen=True)
class CacheSweepReport:
    """Summary emitted after sweeping stale-generation or expired edge cache rows."""

    active_generation: int
    active_param_digest: str
    invalidated_stale_rows: int
    expired_rows_marked: int
    active_rows_remaining: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "active_generation": self.active_generation,
            "active_param_digest": self.active_param_digest,
            "invalidated_stale_rows": self.invalidated_stale_rows,
            "expired_rows_marked": self.expired_rows_marked,
            "active_rows_remaining": self.active_rows_remaining,
        }
