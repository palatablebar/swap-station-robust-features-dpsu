"""Contracts for swap feature lineage journaling and zero-leakage reconciliation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class ReconciliationCheck:
    """Single deterministic check inside a batch reconciliation report."""

    check_name: str
    passed: bool
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "check_name": self.check_name,
            "passed": self.passed,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class ReconciliationReport:
    """Aggregated zero-leakage, generation alignment, and fallback accounting audit."""

    batch_id: str
    reconciled_ok: bool
    checks: tuple[ReconciliationCheck, ...]
    station_count: int
    leaked_events_blocked: int
    empty_buckets_count: int
    ood_rejected_count: int
    fallback_count: int
    tier_breakdown: dict[str, int]
    cache_hits: int
    cache_misses: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "reconciled_ok": self.reconciled_ok,
            "checks": [chk.to_dict() for chk in self.checks],
            "station_count": self.station_count,
            "leaked_events_blocked": self.leaked_events_blocked,
            "empty_buckets_count": self.empty_buckets_count,
            "ood_rejected_count": self.ood_rejected_count,
            "fallback_count": self.fallback_count,
            "tier_breakdown": dict(self.tier_breakdown),
            "cache_hits": self.cache_hits,
            "cache_misses": self.cache_misses,
        }


@dataclass(frozen=True)
class BatchLineageRecord:
    """Persisted WAL lineage audit entry tied to an atomically exported feature batch."""

    batch_id: str
    request_ts: int
    window_start: int
    window_end: int
    schema_generation: int
    param_digest: str
    station_count: int
    leaked_events_blocked: int
    empty_buckets_count: int
    ood_rejected_count: int
    fallback_count: int
    cache_hits: int
    cache_misses: int
    reconciled_ok: bool
    payload_digest: str
    export_path: str
    recorded_at: int
    summary: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "request_ts": self.request_ts,
            "window_start": self.window_start,
            "window_end": self.window_end,
            "schema_generation": self.schema_generation,
            "param_digest": self.param_digest,
            "station_count": self.station_count,
            "leaked_events_blocked": self.leaked_events_blocked,
            "empty_buckets_count": self.empty_buckets_count,
            "ood_rejected_count": self.ood_rejected_count,
            "fallback_count": self.fallback_count,
            "cache_hits": self.cache_hits,
            "cache_misses": self.cache_misses,
            "reconciled_ok": self.reconciled_ok,
            "payload_digest": self.payload_digest,
            "export_path": self.export_path,
            "recorded_at": self.recorded_at,
            "summary": dict(self.summary),
        }
