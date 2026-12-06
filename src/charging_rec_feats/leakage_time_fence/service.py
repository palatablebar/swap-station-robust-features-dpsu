"""Service facade for point-in-time temporal isolation and empty-bucket guarding."""

from __future__ import annotations

from typing import Any, Iterable, Sequence

from charging_rec_feats.leakage_time_fence.contracts import (
    FenceBatchReport,
    FencePolicyConfig,
    FencedStationSlice,
)
from charging_rec_feats.leakage_time_fence.point_in_time_guard import PointInTimeGuard
from charging_rec_feats.station_schema_evolver.contracts import (
    BridgedSwapRecord,
    SchemaGenerationSnapshot,
)


class LeakageTimeFenceService:
    """Applies point-in-time isolation fences bound to active schema generation."""

    def __init__(self, policy: dict[str, Any] | None = None) -> None:
        self._base_config = FencePolicyConfig.from_policy(policy)

    def _resolve_guard(self, snapshot: SchemaGenerationSnapshot) -> PointInTimeGuard:
        allow_equal = bool(
            snapshot.operator_params.get("allow_boundary_equal", self._base_config.allow_boundary_equal)
        )
        cfg = FencePolicyConfig(
            allow_boundary_equal=allow_equal,
            require_label_available_before_decision=(
                self._base_config.require_label_available_before_decision
            ),
            max_allowed_clock_skew_sec=self._base_config.max_allowed_clock_skew_sec,
            empty_bucket_default_wait_sec=self._base_config.empty_bucket_default_wait_sec,
            empty_bucket_default_bays=self._base_config.empty_bucket_default_bays,
        )
        return PointInTimeGuard(cfg)

    def fence_station(
        self,
        station_id: str,
        zone_id: str,
        events: Sequence[BridgedSwapRecord],
        window_start: int,
        decision_ts: int,
        snapshot: SchemaGenerationSnapshot,
    ) -> FencedStationSlice:
        """Isolate valid historical events for one station strictly before decision_ts."""
        guard = self._resolve_guard(snapshot)
        return guard.evaluate_station(
            station_id=station_id,
            zone_id=zone_id,
            events=events,
            window_start=window_start,
            decision_ts=decision_ts,
            snapshot=snapshot,
        )

    def fence_batch(
        self,
        station_zones: dict[str, str],
        events: Iterable[BridgedSwapRecord],
        window_start: int,
        decision_ts: int,
        snapshot: SchemaGenerationSnapshot,
    ) -> FenceBatchReport:
        """Isolate valid historical events across a batch of stations."""
        guard = self._resolve_guard(snapshot)
        return guard.evaluate_batch(
            station_zones=station_zones,
            events=events,
            window_start=window_start,
            decision_ts=decision_ts,
            snapshot=snapshot,
        )

    def assert_zero_leakage(
        self,
        slc: FencedStationSlice,
        snapshot: SchemaGenerationSnapshot,
    ) -> bool:
        """Verify that a fenced station slice obeys strict point-in-time boundaries."""
        guard = self._resolve_guard(snapshot)
        return guard.verify_zero_leakage(slc)

    def safe_bucket_average(
        self,
        values: Sequence[float],
        snapshot: SchemaGenerationSnapshot,
        default: float = 0.0,
    ) -> float:
        """Safely compute mean over a possibly empty metric bucket."""
        return self._resolve_guard(snapshot).safe_mean(values, default=default)
