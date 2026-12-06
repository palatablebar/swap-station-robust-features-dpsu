"""Service facade for Welford battery telemetry standardization and OOD screening."""

from __future__ import annotations

from typing import Any, Iterable, Mapping

from charging_rec_feats.battery_norm_encoder.contracts import (
    EncodedStationFeatures,
    NormEncoderConfig,
    WelfordMetricState,
)
from charging_rec_feats.battery_norm_encoder.welford_encoder import WelfordNormEncoder
from charging_rec_feats.swap_event_window.contracts import StationWindowFeatures


class BatteryNormEncoderService:
    """Fits Welford reference statistics and encodes station feature batches safely."""

    def __init__(self, policy: dict[str, Any] | None = None) -> None:
        self._config = NormEncoderConfig.from_policy(policy)
        self._encoder = WelfordNormEncoder(self._config)

    @property
    def config(self) -> NormEncoderConfig:
        return self._config

    def fit_reference(
        self,
        reference_rows: Iterable[Mapping[str, float]],
    ) -> dict[str, WelfordMetricState]:
        """Fit or update Welford reference statistics from clean baseline observations."""
        return self._encoder.fit_observations(reference_rows)

    def fit_from_window_features(
        self,
        station_windows: Iterable[StationWindowFeatures],
    ) -> dict[str, WelfordMetricState]:
        """Fit Welford statistics from non-empty historical station windows."""
        rows = [
            wf.canonical_features for wf in station_windows if not wf.bucket_empty
        ]
        return self._encoder.fit_observations(rows)

    def stats_snapshot(self) -> dict[str, WelfordMetricState]:
        """Return immutable Welford state snapshot for inspection or audit."""
        return self._encoder.stats_snapshot()

    def encode_station(
        self,
        window_features: StationWindowFeatures,
        ood_z_threshold: float | None = None,
    ) -> EncodedStationFeatures:
        """Encode a single station window with zero-variance and OOD guards."""
        return self._encoder.encode_station(window_features, ood_z_override=ood_z_threshold)

    def encode_batch(
        self,
        station_windows: Mapping[str, StationWindowFeatures],
        ood_z_threshold: float | None = None,
    ) -> dict[str, EncodedStationFeatures]:
        """Encode all stations in deterministic sorted order with single-station invariance."""
        return {
            sid: self._encoder.encode_station(station_windows[sid], ood_z_override=ood_z_threshold)
            for sid in sorted(station_windows)
        }
