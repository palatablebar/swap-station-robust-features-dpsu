"""Service facade for half-open swap event window assembly."""

from __future__ import annotations

from typing import Any, Sequence

from charging_rec_feats.leakage_time_fence.service import LeakageTimeFenceService
from charging_rec_feats.station_schema_evolver.contracts import SchemaGenerationSnapshot
from charging_rec_feats.station_schema_evolver.service import StationSchemaEvolverService
from charging_rec_feats.swap_event_window.contracts import (
    StationWindowFeatures,
    WindowBatchResult,
    WindowSpec,
)
from charging_rec_feats.swap_event_window.window_aggregator import HalfOpenWindowAggregator


class SwapEventWindowService:
    """Bridges raw telemetry, applies temporal fences, and aggregates half-open windows."""

    def __init__(
        self,
        schema_service: StationSchemaEvolverService,
        fence_service: LeakageTimeFenceService,
        policy: dict[str, Any] | None = None,
    ) -> None:
        self._schema_service = schema_service
        self._fence_service = fence_service
        window_cfg = (policy or {}).get("window", {})
        self._default_window_sec = int(window_cfg.get("default_window_sec", 900))
        self._dedup_by_event_id = bool(window_cfg.get("dedup_by_event_id", True))
        self._aggregator = HalfOpenWindowAggregator()

    def build_window_spec(
        self,
        request_ts: int,
        window_sec: int | None = None,
        snapshot: SchemaGenerationSnapshot | None = None,
    ) -> WindowSpec:
        """Resolve [start_ts, end_ts) honoring schema generation operator parameters."""
        active = snapshot or self._schema_service.current_snapshot()
        resolved_sec = int(
            window_sec
            if window_sec is not None
            else active.operator_params.get("window_sec", self._default_window_sec)
        )
        return WindowSpec(
            start_ts=request_ts - resolved_sec,
            end_ts=request_ts,
            dedup_by_event_id=self._dedup_by_event_id,
        )

    def assemble_single_station(
        self,
        station_id: str,
        zone_id: str,
        raw_events: Sequence[dict[str, Any]],
        request_ts: int,
        window_sec: int | None = None,
        snapshot: SchemaGenerationSnapshot | None = None,
    ) -> StationWindowFeatures:
        """Assemble features for one station independently of any peer stations."""
        active = snapshot or self._schema_service.current_snapshot()
        window = self.build_window_spec(request_ts=request_ts, window_sec=window_sec, snapshot=active)
        bridged = self._schema_service.bridge_batch(raw_events, snapshot=active)
        fenced = self._fence_service.fence_station(
            station_id=station_id,
            zone_id=zone_id,
            events=bridged,
            window_start=window.start_ts,
            decision_ts=window.end_ts,
            snapshot=active,
        )
        return self._aggregator.aggregate_station_slice(fenced, window)

    def assemble_batch(
        self,
        station_zones: dict[str, str],
        raw_events: Sequence[dict[str, Any]],
        request_ts: int,
        window_sec: int | None = None,
        snapshot: SchemaGenerationSnapshot | None = None,
    ) -> WindowBatchResult:
        """Assemble features for a batch of stations with exact single-station invariance."""
        active = snapshot or self._schema_service.current_snapshot()
        window = self.build_window_spec(request_ts=request_ts, window_sec=window_sec, snapshot=active)
        bridged = self._schema_service.bridge_batch(raw_events, snapshot=active)
        fence_report = self._fence_service.fence_batch(
            station_zones=station_zones,
            events=bridged,
            window_start=window.start_ts,
            decision_ts=window.end_ts,
            snapshot=active,
        )

        features_by_station: dict[str, StationWindowFeatures] = {}
        total_dedup = 0
        empty_list: list[str] = []
        for station_id in sorted(fence_report.slices_by_station):
            slc = fence_report.slices_by_station[station_id]
            assembled = self._aggregator.aggregate_station_slice(slc, window)
            features_by_station[station_id] = assembled
            total_dedup += assembled.dedup_dropped_count
            if assembled.bucket_empty:
                empty_list.append(station_id)

        return WindowBatchResult(
            window=window,
            schema_generation=active.generation,
            param_digest=active.param_digest,
            station_features=features_by_station,
            total_events_admitted=sum(f.event_count for f in features_by_station.values()),
            total_dedup_dropped=total_dedup,
            total_leaked_blocked=fence_report.total_leaked_blocked,
            empty_stations=tuple(empty_list),
        )

    def partition_adjacent_windows(
        self,
        raw_events: Sequence[dict[str, Any]],
        windows: Sequence[WindowSpec],
        snapshot: SchemaGenerationSnapshot | None = None,
    ) -> dict[tuple[int, int], list[str]]:
        """Partition raw event IDs across adjacent half-open windows without overlap."""
        active = snapshot or self._schema_service.current_snapshot()
        bridged = self._schema_service.bridge_batch(raw_events, snapshot=active)
        partitioned = self._aggregator.split_adjacent_windows(bridged, windows)
        return {
            bounds: [rec.event_id for rec in recs] for bounds, recs in partitioned.items()
        }
