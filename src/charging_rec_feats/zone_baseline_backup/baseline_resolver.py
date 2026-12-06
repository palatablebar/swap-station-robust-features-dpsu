"""Multi-tier zone historical baseline resolver for cold-start and offline stations."""

from __future__ import annotations

import datetime
import math
from typing import Iterable, Mapping

from charging_rec_feats.battery_norm_encoder.contracts import EncodedStationFeatures
from charging_rec_feats.station_schema_evolver.contracts import SchemaGenerationSnapshot
from charging_rec_feats.swap_event_window.contracts import StationWindowFeatures
from charging_rec_feats.zone_baseline_backup.contracts import (
    TIER_CITY_CONSERVATIVE,
    TIER_PARTIAL_REALTIME,
    TIER_REALTIME,
    TIER_STATION_RECENT,
    TIER_ZONE_ALLDAY,
    TIER_ZONE_TIMESLOT,
    FallbackPolicyConfig,
    ResolvedStationFeature,
    StationHealthContext,
    ZoneBaselineProfile,
)

CANONICAL_METRIC_ORDER: tuple[str, ...] = (
    "full_charged_bays",
    "queue_length",
    "queue_wait_sec",
    "swap_cycle_sec",
    "pack_soh_ratio",
    "grid_load_kw",
)


def extract_time_slot(request_ts: int, tz_offset_hours: int = 8) -> tuple[int, str]:
    """Convert Unix timestamp to local hour slot (0..23) and day_type (weekday/weekend)."""
    tz = datetime.timezone(datetime.timedelta(hours=tz_offset_hours))
    dt = datetime.datetime.fromtimestamp(int(request_ts), tz=tz)
    day_type = "weekend" if dt.weekday() >= 5 else "weekday"
    return dt.hour, day_type


class ZoneBaselineResolver:
    """Resolves serving features through L0 -> L1 -> L2 -> L3 -> L4 fallback hierarchy."""

    def __init__(
        self,
        config: FallbackPolicyConfig,
        profiles: Iterable[ZoneBaselineProfile] = (),
    ) -> None:
        self._config = config
        self._timeslot_index: dict[tuple[str, int, str], ZoneBaselineProfile] = {}
        self._allday_index: dict[str, ZoneBaselineProfile] = {}
        self.register_profiles(profiles)

    def register_profiles(self, profiles: Iterable[ZoneBaselineProfile]) -> None:
        """Index zone timeslot and all-day baselines deterministically."""
        for profile in profiles:
            if profile.hour_slot is not None:
                key = (profile.zone_id, int(profile.hour_slot), profile.day_type)
                self._timeslot_index[key] = profile
            else:
                self._allday_index[profile.zone_id] = profile

        # Derive zone all-day average automatically when only timeslot profiles exist.
        by_zone: dict[str, list[ZoneBaselineProfile]] = {}
        for profile in self._timeslot_index.values():
            by_zone.setdefault(profile.zone_id, []).append(profile)
        for zone_id, zone_profiles in sorted(by_zone.items()):
            if zone_id in self._allday_index:
                continue
            metric_keys = sorted({k for p in zone_profiles for k in p.metrics})
            averaged = {
                k: round(
                    sum(p.metrics[k] for p in zone_profiles if k in p.metrics)
                    / max(1, sum(1 for p in zone_profiles if k in p.metrics)),
                    6,
                )
                for k in metric_keys
            }
            self._allday_index[zone_id] = ZoneBaselineProfile(
                zone_id=zone_id,
                hour_slot=None,
                day_type="all",
                sample_stations=max(p.sample_stations for p in zone_profiles),
                metrics=averaged,
            )

    def detect_fallback_reasons(
        self,
        window_features: StationWindowFeatures,
        encoded_features: EncodedStationFeatures,
        health: StationHealthContext | None,
        request_ts: int,
    ) -> tuple[str, ...]:
        """Inspect station state to identify every reason requiring fallback."""
        reasons: list[str] = []
        if health is not None and health.is_new_station:
            reasons.append("new_station_cold_start")
        if health is not None and health.is_offline:
            reasons.append("station_offline")
        if window_features.bucket_empty or window_features.event_count < self._config.min_station_events:
            reasons.append("empty_time_bucket")
        if encoded_features.ood_rejected:
            reasons.append("ood_telemetry_rejected")

        latest_ts = window_features.latest_event_ts
        if health is not None and health.last_heartbeat_ts is not None:
            latest_ts = (
                health.last_heartbeat_ts
                if latest_ts is None
                else max(latest_ts, health.last_heartbeat_ts)
            )
        if latest_ts is not None and (request_ts - latest_ts) > self._config.stale_heartbeat_sec:
            reasons.append("stale_heartbeat")
        return tuple(reasons)

    def resolve_station(
        self,
        window_features: StationWindowFeatures,
        encoded_features: EncodedStationFeatures,
        snapshot: SchemaGenerationSnapshot,
        request_ts: int,
        health: StationHealthContext | None = None,
    ) -> ResolvedStationFeature:
        """Resolve final features for a station, cascading to zone/city baseline when needed."""
        reasons = self.detect_fallback_reasons(
            window_features=window_features,
            encoded_features=encoded_features,
            health=health,
            request_ts=request_ts,
        )

        if not reasons:
            conf = float(self._config.confidence_by_tier.get(TIER_REALTIME, 1.0))
            rec_score = round(encoded_features.readiness_score * conf, 6)
            effective_metrics, field_provenance = self._complete_live_metrics(window_features, health)
            return ResolvedStationFeature(
                station_id=window_features.station_id,
                zone_id=window_features.zone_id,
                window_start=window_features.window_start,
                window_end=window_features.window_end,
                schema_generation=snapshot.generation,
                param_digest=snapshot.param_digest,
                serving_tier=TIER_REALTIME,
                used_fallback=False,
                fallback_reasons=(),
                confidence=conf,
                effective_metrics=effective_metrics,
                normalized_features=dict(encoded_features.normalized_features),
                recommendation_score=rec_score,
                baseline_source_tag=f"live:{window_features.station_id}:g{snapshot.generation}",
                missing_fields=tuple(window_features.missing_fields),
                field_provenance=field_provenance,
            )

        tier, metrics, source_tag = self._select_fallback_tier(
            zone_id=window_features.zone_id,
            request_ts=request_ts,
            health=health,
        )
        conf = float(self._config.confidence_by_tier.get(tier, 0.35))
        synth_norm = self._synthesize_fallback_norm(metrics)
        base_readiness = self._baseline_readiness(metrics)
        rec_score = round(base_readiness * conf, 6)

        return ResolvedStationFeature(
            station_id=window_features.station_id,
            zone_id=window_features.zone_id,
            window_start=window_features.window_start,
            window_end=window_features.window_end,
            schema_generation=snapshot.generation,
            param_digest=snapshot.param_digest,
            serving_tier=tier,
            used_fallback=True,
            fallback_reasons=reasons,
            confidence=conf,
            effective_metrics=metrics,
            normalized_features=synth_norm,
            recommendation_score=rec_score,
            baseline_source_tag=f"{source_tag}:g{snapshot.generation}",
            missing_fields=tuple(window_features.missing_fields),
            field_provenance={field: source_tag for field in sorted(metrics)},
        )

    def _complete_live_metrics(
        self,
        window_features: StationWindowFeatures,
        health: StationHealthContext | None,
    ) -> tuple[dict[str, float], dict[str, str]]:
        """Fill never-reported canonical fields from recoverable baselines.

        Observed window means stay untouched; missing fields are restored from the
        station's own recent healthy snapshot or the four-tier zone/city hierarchy
        and every source is recorded. The original missing mask remains on the
        resolved feature so the zero-fill mistake cannot become irreversible.
        """
        effective = {k: float(v) for k, v in window_features.canonical_features.items()}
        provenance: dict[str, str] = {field: "live_window_mean" for field in effective}
        for field in window_features.missing_fields:
            if field in effective:
                continue
            value, tag = self.recover_field_value(
                field=field,
                zone_id=window_features.zone_id,
                request_ts=window_features.window_end,
                health=health,
            )
            effective[field] = value
            provenance[field] = f"missing_recovered:{tag}"
        return effective, provenance

    def recover_field_value(
        self,
        field: str,
        zone_id: str,
        request_ts: int,
        health: StationHealthContext | None = None,
    ) -> tuple[float, str]:
        """Recover a single missing/anomalous canonical field through L1 -> L4 sources."""
        city_default = float(self._config.city_conservative_defaults.get(field, 0.0))

        if (
            health is not None
            and not health.is_new_station
            and health.recent_healthy_metrics
            and field in health.recent_healthy_metrics
        ):
            return round(float(health.recent_healthy_metrics[field]), 6), f"station_recent:{health.station_id}"

        hour_slot, day_type = extract_time_slot(request_ts)
        slot_profile = self._timeslot_index.get((zone_id, int(hour_slot), day_type))
        if slot_profile is not None and field in slot_profile.metrics:
            return round(float(slot_profile.metrics[field]), 6), f"zone_slot:{zone_id}:h{hour_slot:02d}:{day_type}"

        for offset in (-1, 1):
            neighbor_hour = (int(hour_slot) + offset) % 24
            neighbor = self._timeslot_index.get((zone_id, neighbor_hour, day_type))
            if neighbor is not None and field in neighbor.metrics:
                return (
                    round(float(neighbor.metrics[field]), 6),
                    f"zone_slot_adj:{zone_id}:h{neighbor_hour:02d}:{day_type}",
                )

        allday_profile = self._allday_index.get(zone_id)
        if allday_profile is not None and field in allday_profile.metrics:
            return round(float(allday_profile.metrics[field]), 6), f"zone_allday:{zone_id}"

        return city_default, "city_conservative:default"

    def resolve_partial_anomaly(
        self,
        window_features: StationWindowFeatures,
        encoded_features: EncodedStationFeatures,
        healthy_metrics: Mapping[str, float],
        confidence: float,
        snapshot: SchemaGenerationSnapshot,
        request_ts: int,
        health: StationHealthContext | None = None,
        anomaly_field_count: int = 0,
        quarantine_reason: str = "single_reading_anomaly_quarantined",
    ) -> ResolvedStationFeature:
        """Keep healthy live indicators while quarantining one anomalous reading.

        Fields with healthy readings use the robust healthy-only mean; fields whose
        readings were all quarantined (or never reported) are restored through the
        baseline hierarchy with explicit provenance. Confidence is supplied by the
        entry-adjudicated ranking policy and must stay strictly below full confidence
        for an anomaly-marked station.
        """
        effective: dict[str, float] = {}
        provenance: dict[str, str] = {}
        unrecovered_fields: list[str] = []
        for field in CANONICAL_METRIC_ORDER:
            healthy_value = healthy_metrics.get(field)
            if healthy_value is not None and math.isfinite(float(healthy_value)):
                effective[field] = round(float(healthy_value), 6)
                provenance[field] = "live_healthy_reading_mean"
            else:
                value, tag = self.recover_field_value(
                    field=field,
                    zone_id=window_features.zone_id,
                    request_ts=request_ts,
                    health=health,
                )
                effective[field] = value
                provenance[field] = f"anomaly_quarantine_recovered:{tag}"
                unrecovered_fields.append(field)

        applied_conf = max(0.0, min(1.0, float(confidence)))
        reasons: list[str] = [quarantine_reason]
        for field in unrecovered_fields:
            reasons.append(f"quarantined_field_recovered:{field}")
        for field in window_features.missing_fields:
            reasons.append(f"missing_field_preserved:{field}")

        base_readiness = self._baseline_readiness(effective)
        rec_score = round(base_readiness * applied_conf, 6)
        return ResolvedStationFeature(
            station_id=window_features.station_id,
            zone_id=window_features.zone_id,
            window_start=window_features.window_start,
            window_end=window_features.window_end,
            schema_generation=snapshot.generation,
            param_digest=snapshot.param_digest,
            serving_tier=TIER_PARTIAL_REALTIME,
            used_fallback=True,
            fallback_reasons=tuple(reasons),
            confidence=round(applied_conf, 6),
            effective_metrics=effective,
            normalized_features=dict(encoded_features.normalized_features),
            recommendation_score=rec_score,
            baseline_source_tag=f"partial_confidence:{window_features.station_id}:g{snapshot.generation}",
            missing_fields=tuple(window_features.missing_fields),
            field_provenance=provenance,
        )

    def _select_fallback_tier(
        self,
        zone_id: str,
        request_ts: int,
        health: StationHealthContext | None,
    ) -> tuple[str, dict[str, float], str]:
        # Tier 1: Station own recent healthy metrics (not eligible for newly commissioned stations).
        if (
            health is not None
            and not health.is_new_station
            and health.recent_healthy_metrics
        ):
            return (
                TIER_STATION_RECENT,
                {k: round(float(v), 6) for k, v in sorted(health.recent_healthy_metrics.items())},
                f"station_recent:{health.station_id}",
            )

        hour_slot, day_type = extract_time_slot(request_ts)

        # Tier 2: Same urban zone + exact hour slot + weekday/weekend profile.
        slot_profile = self._timeslot_index.get((zone_id, hour_slot, day_type))
        if slot_profile is not None:
            return (
                TIER_ZONE_TIMESLOT,
                dict(slot_profile.metrics),
                f"zone_slot:{zone_id}:h{hour_slot:02d}:{day_type}",
            )

        # Tier 2b: Nearest hour slot within +-1 hour in same zone & day_type.
        for offset in (-1, 1):
            neighbor_hour = (hour_slot + offset) % 24
            neighbor = self._timeslot_index.get((zone_id, neighbor_hour, day_type))
            if neighbor is not None:
                return (
                    TIER_ZONE_TIMESLOT,
                    dict(neighbor.metrics),
                    f"zone_slot_adj:{zone_id}:h{neighbor_hour:02d}:{day_type}",
                )

        # Tier 3: Same urban zone all-day aggregated baseline.
        allday_profile = self._allday_index.get(zone_id)
        if allday_profile is not None:
            return (
                TIER_ZONE_ALLDAY,
                dict(allday_profile.metrics),
                f"zone_allday:{zone_id}",
            )

        # Tier 4: City-wide conservative fallback baseline.
        return (
            TIER_CITY_CONSERVATIVE,
            dict(self._config.city_conservative_defaults),
            "city_conservative:default",
        )

    def _synthesize_fallback_norm(self, metrics: Mapping[str, float]) -> dict[str, float]:
        """Express fallback metrics relative to city conservative center in bounded [-2, 2]."""
        center = self._config.city_conservative_defaults
        scales = {
            "full_charged_bays": 4.0,
            "queue_length": 3.0,
            "queue_wait_sec": 180.0,
            "swap_cycle_sec": 60.0,
            "pack_soh_ratio": 0.05,
            "grid_load_kw": 150.0,
        }
        result: dict[str, float] = {}
        for key in sorted(center):
            val = float(metrics.get(key, center[key]))
            z_approx = (val - float(center[key])) / scales.get(key, 1.0)
            result[key] = round(max(-2.0, min(2.0, z_approx)), 6)
        return result

    @staticmethod
    def _baseline_readiness(metrics: Mapping[str, float]) -> float:
        bays = float(metrics.get("full_charged_bays", 5.0))
        queue = float(metrics.get("queue_length", 3.0))
        wait = float(metrics.get("queue_wait_sec", 270.0))
        soh = float(metrics.get("pack_soh_ratio", 0.91))
        logit = (0.18 * (bays - 4.0)) - (0.22 * queue) - (0.0025 * (wait - 240.0)) + (4.0 * (soh - 0.9))
        logit = max(-10.0, min(10.0, logit))
        return round(1.0 / (1.0 + math.exp(-logit)), 6)
