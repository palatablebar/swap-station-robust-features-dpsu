"""Service facade for the entry-adjudicated swap station guidance ranking layer."""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from charging_rec_feats.battery_norm_encoder.contracts import EncodedStationFeatures, NormEncoderConfig
from charging_rec_feats.guidance_ranking.contracts import (
    ANOMALY_MODE_STATION_FALLBACK,
    GuidanceRankingBatch,
    GuidanceRankingConfig,
    ReadingQualityReport,
    normalize_anomaly_mode,
)
from charging_rec_feats.guidance_ranking.quality_scanner import ReadingQualityScanner
from charging_rec_feats.guidance_ranking.ranker import GuidanceRanker
from charging_rec_feats.station_schema_evolver.contracts import BridgedSwapRecord
from charging_rec_feats.swap_event_window.contracts import StationWindowFeatures
from charging_rec_feats.zone_baseline_backup.contracts import ResolvedStationFeature


#: Payload keys (beyond the policy file) that may carry the entry adjudication.
_TOP_LEVEL_MODE_KEYS = (
    "anomaly_mode",
    "ranking_mode",
    "guidance_mode",
    "anomaly_strategy",
    "anomaly_handling",
)
_SECTION_KEYS = (
    "guidance_ranking",
    "ranking_policy",
    "guidance_policy",
    "ranking",
    "anomaly_policy",
)


class GuidanceRankingService:
    """Resolves the ranking policy at the feature-build entry and runs the ranker."""

    def __init__(self, policy: dict[str, Any] | None = None) -> None:
        self._policy = policy or {}
        self._default_config = GuidanceRankingConfig.from_policy(self._policy)
        bounds = NormEncoderConfig.from_policy(self._policy).physical_bounds
        self._scanner = ReadingQualityScanner(physical_bounds=bounds)
        self._ranker = GuidanceRanker()

    @property
    def default_config(self) -> GuidanceRankingConfig:
        return self._default_config

    def resolve_config(
        self,
        payload: Mapping[str, Any] | None = None,
        anomaly_mode: str | None = None,
        ranking_policy: Mapping[str, Any] | None = None,
    ) -> GuidanceRankingConfig:
        """Resolve effective ranking policy with explicit entry knobs winning.

        Precedence (low -> high): policy file ``guidance_ranking`` section,
        payload ranking section, payload top-level mode shorthand, explicit
        ``ranking_policy`` argument, explicit ``anomaly_mode`` argument (CLI/API).
        """
        config = self._default_config
        payload = payload or {}

        section_overrides: dict[str, Any] = {}
        for key in _SECTION_KEYS:
            section = payload.get(key)
            if isinstance(section, Mapping):
                section_overrides.update(dict(section))
        if section_overrides:
            config = config.with_overrides(section_overrides)

        for key in _TOP_LEVEL_MODE_KEYS:
            if payload.get(key) is not None:
                config = config.with_overrides({"anomaly_mode": payload[key]})
                break

        # ``anomaly_policy`` may be a plain mode string as well as a policy object.
        anomaly_policy = payload.get("anomaly_policy")
        if isinstance(anomaly_policy, str) and anomaly_policy.strip():
            config = config.with_overrides({"anomaly_mode": anomaly_policy})

        if ranking_policy:
            config = config.with_overrides(dict(ranking_policy))

        if anomaly_mode is not None and str(anomaly_mode) != "":
            canonical = normalize_anomaly_mode(anomaly_mode, default=config.anomaly_mode)
            config = config.with_overrides({"anomaly_mode": canonical})

        # Final validation/normalization of whatever reached us.
        return GuidanceRankingConfig.from_overrides(config.to_dict())

    def scan_station(
        self,
        station_id: str,
        records: Sequence[BridgedSwapRecord],
    ) -> ReadingQualityReport:
        """Run reading-level anomaly quarantine scan for one station slice."""
        return self._scanner.scan(station_id, records)

    def scan_batch(
        self,
        slices: Mapping[str, Any],
    ) -> dict[str, ReadingQualityReport]:
        """Scan every fenced slice deterministically in sorted station order."""
        reports: dict[str, ReadingQualityReport] = {}
        for station_id in sorted(slices):
            slc = slices[station_id]
            reports[station_id] = self._scanner.scan(station_id, slc.admitted_events)
        return reports

    def rank_batch(
        self,
        *,
        resolved_map: Mapping[str, ResolvedStationFeature],
        window_map: Mapping[str, StationWindowFeatures],
        encoded_map: Mapping[str, EncodedStationFeatures],
        quality_map: Mapping[str, ReadingQualityReport],
        config: GuidanceRankingConfig | None = None,
    ) -> GuidanceRankingBatch:
        """Produce the final ordered guidance views with visible evidence."""
        effective_config = config or self._default_config
        return self._ranker.rank(
            resolved_map=resolved_map,
            window_map=window_map,
            encoded_map=encoded_map,
            quality_map=quality_map,
            config=effective_config,
        )

    @staticmethod
    def default_mode() -> str:
        return ANOMALY_MODE_STATION_FALLBACK


__all__ = ["GuidanceRankingService"]
