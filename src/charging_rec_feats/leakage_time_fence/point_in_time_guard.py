"""Point-in-time temporal guard blocking future leakage and safeguarding empty buckets."""

from __future__ import annotations

import math
from typing import Iterable, Sequence

from charging_rec_feats.leakage_time_fence.contracts import (
    FenceBatchReport,
    FencePolicyConfig,
    FencedStationSlice,
    LeakageViolation,
)
from charging_rec_feats.station_schema_evolver.contracts import (
    BridgedSwapRecord,
    SchemaGenerationSnapshot,
)


class PointInTimeGuard:
    """Enforces temporal causality [window_start, decision_ts) and safe empty-bucket isolation."""

    def __init__(self, config: FencePolicyConfig) -> None:
        self._config = config

    def evaluate_station(
        self,
        station_id: str,
        zone_id: str,
        events: Sequence[BridgedSwapRecord],
        window_start: int,
        decision_ts: int,
        snapshot: SchemaGenerationSnapshot,
    ) -> FencedStationSlice:
        """Filter a single station's stream with strict point-in-time boundary checks."""
        if window_start >= decision_ts:
            raise ValueError(
                f"Invalid fence window [{window_start}, {decision_ts}): window_start must be < decision_ts."
            )

        effective_cutoff = decision_ts + max(0, self._config.max_allowed_clock_skew_sec)
        admitted: list[BridgedSwapRecord] = []
        violations: list[LeakageViolation] = []
        dropped_stale = 0

        for record in events:
            if record.station_id != station_id:
                continue

            # strictly reject future event_ts and exact decision_ts boundary unless allowed.
            is_future_event = (
                record.event_ts > effective_cutoff
                if self._config.allow_boundary_equal
                else record.event_ts >= effective_cutoff
            )
            if is_future_event:
                reason = "boundary_equal_event" if record.event_ts == decision_ts else "future_event_ts"
                violations.append(
                    LeakageViolation(
                        event_id=record.event_id,
                        station_id=station_id,
                        event_ts=record.event_ts,
                        label_available_ts=record.label_available_ts,
                        decision_ts=decision_ts,
                        reason=reason,
                        future_delta_sec=record.event_ts - decision_ts,
                    )
                )
                continue

            # block retroactively labeled events whose outcome became known after decision_ts.
            if (
                self._config.require_label_available_before_decision
                and record.label_available_ts > effective_cutoff
            ):
                violations.append(
                    LeakageViolation(
                        event_id=record.event_id,
                        station_id=station_id,
                        event_ts=record.event_ts,
                        label_available_ts=record.label_available_ts,
                        decision_ts=decision_ts,
                        reason="future_label_available_ts",
                        future_delta_sec=record.label_available_ts - decision_ts,
                    )
                )
                continue

            if record.event_ts < window_start:
                dropped_stale += 1
                continue

            admitted.append(record)

        # Deterministic chronological order ensures single vs batch invariance downstream.
        admitted.sort(key=lambda item: (item.event_ts, item.event_id))
        violations.sort(key=lambda item: (item.event_ts, item.event_id))

        # empty buckets must never cause ZeroDivisionError or NaN; mark explicitly.
        bucket_empty = len(admitted) == 0
        safe_defaults = self._build_safe_empty_defaults() if bucket_empty else {}

        return FencedStationSlice(
            station_id=station_id,
            zone_id=zone_id,
            window_start=window_start,
            decision_ts=decision_ts,
            schema_generation=snapshot.generation,
            param_digest=snapshot.param_digest,
            admitted_events=tuple(admitted),
            violations=tuple(violations),
            dropped_stale_count=dropped_stale,
            bucket_empty=bucket_empty,
            safe_empty_defaults=safe_defaults,
        )

    def evaluate_batch(
        self,
        station_zones: dict[str, str],
        events: Iterable[BridgedSwapRecord],
        window_start: int,
        decision_ts: int,
        snapshot: SchemaGenerationSnapshot,
    ) -> FenceBatchReport:
        """Evaluate point-in-time slices independently for every station in station_zones."""
        grouped: dict[str, list[BridgedSwapRecord]] = {sid: [] for sid in station_zones}
        resolved_zones = dict(station_zones)

        for record in events:
            grouped.setdefault(record.station_id, []).append(record)
            resolved_zones.setdefault(record.station_id, record.zone_id)

        slices: dict[str, FencedStationSlice] = {}
        total_admitted = 0
        total_blocked = 0
        total_stale = 0
        empty_ids: list[str] = []

        for station_id in sorted(grouped):
            slc = self.evaluate_station(
                station_id=station_id,
                zone_id=resolved_zones[station_id],
                events=grouped[station_id],
                window_start=window_start,
                decision_ts=decision_ts,
                snapshot=snapshot,
            )
            slices[station_id] = slc
            total_admitted += slc.admitted_count
            total_blocked += slc.leaked_blocked_count
            total_stale += slc.dropped_stale_count
            if slc.bucket_empty:
                empty_ids.append(station_id)

        return FenceBatchReport(
            request_ts=decision_ts,
            window_start=window_start,
            window_end=decision_ts,
            schema_generation=snapshot.generation,
            param_digest=snapshot.param_digest,
            slices_by_station=slices,
            total_admitted=total_admitted,
            total_leaked_blocked=total_blocked,
            total_stale_dropped=total_stale,
            empty_station_ids=tuple(empty_ids),
        )

    def verify_zero_leakage(self, slc: FencedStationSlice) -> bool:
        """Post-condition check verifying no admitted event crosses the decision timestamp."""
        cutoff = slc.decision_ts + max(0, self._config.max_allowed_clock_skew_sec)
        for rec in slc.admitted_events:
            if self._config.allow_boundary_equal:
                if rec.event_ts > cutoff:
                    return False
            else:
                if rec.event_ts >= cutoff:
                    return False
            if self._config.require_label_available_before_decision and rec.label_available_ts > cutoff:
                return False
            if rec.event_ts < slc.window_start:
                return False
        return True

    def safe_mean(self, values: Sequence[float], default: float = 0.0) -> float:
        """Compute finite mean safely on empty or non-finite buckets."""
        finite = [float(v) for v in values if isinstance(v, (int, float)) and math.isfinite(float(v))]
        if not finite:
            return float(default)
        return round(sum(finite) / len(finite), 6)

    def _build_safe_empty_defaults(self) -> dict[str, float]:
        return {
            "full_charged_bays": float(self._config.empty_bucket_default_bays),
            "queue_length": 0.0,
            "queue_wait_sec": float(self._config.empty_bucket_default_wait_sec),
            "swap_cycle_sec": 240.0,
            "pack_soh_ratio": 0.92,
            "grid_load_kw": 0.0,
        }
