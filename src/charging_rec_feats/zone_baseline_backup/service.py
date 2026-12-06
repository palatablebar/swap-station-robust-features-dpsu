"""Service facade for multi-tier zone historical baseline cold-start fallback."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Iterable, Mapping

from charging_rec_feats.battery_norm_encoder.contracts import EncodedStationFeatures
from charging_rec_feats.station_schema_evolver.contracts import SchemaGenerationSnapshot
from charging_rec_feats.swap_event_window.contracts import StationWindowFeatures
from charging_rec_feats.zone_baseline_backup.baseline_resolver import ZoneBaselineResolver
from charging_rec_feats.zone_baseline_backup.contracts import (
    FallbackPolicyConfig,
    ResolvedStationFeature,
    StationHealthContext,
    ZoneBaselineProfile,
)


class ZoneBaselineBackupService:
    """Provides zone-aware multi-tier fallback features for new, offline, or OOD stations."""

    def __init__(
        self,
        policy: dict[str, Any] | None = None,
        profiles: Iterable[ZoneBaselineProfile] = (),
    ) -> None:
        self._config = FallbackPolicyConfig.from_policy(policy)
        self._resolver = ZoneBaselineResolver(self._config, profiles=profiles)

    def load_profiles_from_file(self, path: str | Path) -> int:
        """Load zone baseline profiles from a JSON file and return count loaded."""
        with open(path, "r", encoding="utf-8") as handle:
            raw = json.load(handle)
        items = raw.get("baselines", raw) if isinstance(raw, dict) else raw
        parsed = [ZoneBaselineProfile.from_dict(item) for item in items]
        self._resolver.register_profiles(parsed)
        return len(parsed)

    def register_profiles(self, profiles: Iterable[ZoneBaselineProfile]) -> None:
        """Register additional zone baseline profiles at runtime."""
        self._resolver.register_profiles(profiles)

    def resolve_station(
        self,
        window_features: StationWindowFeatures,
        encoded_features: EncodedStationFeatures,
        snapshot: SchemaGenerationSnapshot,
        request_ts: int,
        health: StationHealthContext | None = None,
    ) -> ResolvedStationFeature:
        """Resolve a single station through live vs fallback tiers."""
        return self._resolver.resolve_station(
            window_features=window_features,
            encoded_features=encoded_features,
            snapshot=snapshot,
            request_ts=request_ts,
            health=health,
        )

    def recover_field_value(
        self,
        field: str,
        zone_id: str,
        request_ts: int,
        health: StationHealthContext | None = None,
    ) -> tuple[float, str]:
        """Recover one missing/anomalous canonical field through the baseline hierarchy."""
        return self._resolver.recover_field_value(
            field=field,
            zone_id=zone_id,
            request_ts=request_ts,
            health=health,
        )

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
        """Resolve an isolated-anomaly station by keeping healthy indicators at reduced confidence."""
        return self._resolver.resolve_partial_anomaly(
            window_features=window_features,
            encoded_features=encoded_features,
            healthy_metrics=healthy_metrics,
            confidence=confidence,
            snapshot=snapshot,
            request_ts=request_ts,
            health=health,
            anomaly_field_count=anomaly_field_count,
            quarantine_reason=quarantine_reason,
        )

    def resolve_batch(
        self,
        window_map: Mapping[str, StationWindowFeatures],
        encoded_map: Mapping[str, EncodedStationFeatures],
        snapshot: SchemaGenerationSnapshot,
        request_ts: int,
        health_map: Mapping[str, StationHealthContext] | None = None,
    ) -> dict[str, ResolvedStationFeature]:
        """Resolve all stations in deterministic sorted order."""
        contexts = health_map or {}
        resolved: dict[str, ResolvedStationFeature] = {}
        for station_id in sorted(window_map):
            resolved[station_id] = self._resolver.resolve_station(
                window_features=window_map[station_id],
                encoded_features=encoded_map[station_id],
                snapshot=snapshot,
                request_ts=request_ts,
                health=contexts.get(station_id),
            )
        return resolved
