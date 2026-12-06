"""Welford running statistics engine with zero-variance guard and OOD queue detector."""

from __future__ import annotations

import math
from typing import Iterable, Mapping

from charging_rec_feats.battery_norm_encoder.contracts import (
    EncodedStationFeatures,
    NormEncoderConfig,
    OodAlert,
    WelfordMetricState,
)
from charging_rec_feats.swap_event_window.contracts import StationWindowFeatures


class _WelfordAccumulator:
    """Numerically stable Welford one-pass mean and variance accumulator."""

    def __init__(self, feature_name: str) -> None:
        self.feature_name = feature_name
        self.count = 0
        self.mean = 0.0
        self.m2 = 0.0

    def update(self, value: float) -> None:
        if not math.isfinite(value):
            return
        self.count += 1
        delta = value - self.mean
        self.mean += delta / self.count
        delta2 = value - self.mean
        self.m2 += delta * delta2

    def snapshot(self) -> WelfordMetricState:
        if self.count < 2:
            variance = 0.0
        else:
            variance = max(0.0, self.m2 / (self.count - 1))
        return WelfordMetricState(
            feature_name=self.feature_name,
            count=self.count,
            mean=self.mean,
            m2=self.m2,
            variance=variance,
            std=math.sqrt(variance),
        )


class WelfordNormEncoder:
    """Encodes swap station metrics safely against zero-variance and OOD anomalies."""

    def __init__(self, config: NormEncoderConfig) -> None:
        self._config = config
        self._accumulators: dict[str, _WelfordAccumulator] = {}

    def fit_observations(self, feature_rows: Iterable[Mapping[str, float]]) -> dict[str, WelfordMetricState]:
        """Update Welford statistics using in-bounds finite reference observations."""
        for row in feature_rows:
            for name, raw_val in sorted(row.items()):
                val = float(raw_val)
                if not math.isfinite(val):
                    continue
                bounds = self._config.physical_bounds.get(name)
                if bounds is not None and not (bounds[0] <= val <= bounds[1]):
                    # Exclude physically impossible sensor glitches from reference distribution.
                    continue
                acc = self._accumulators.setdefault(name, _WelfordAccumulator(name))
                acc.update(val)
        return self.stats_snapshot()

    def stats_snapshot(self) -> dict[str, WelfordMetricState]:
        return {name: acc.snapshot() for name, acc in sorted(self._accumulators.items())}

    def encode_station(
        self,
        window_features: StationWindowFeatures,
        ood_z_override: float | None = None,
    ) -> EncodedStationFeatures:
        """Standardize station metrics without mutating reference Welford stats."""
        z_limit = float(ood_z_override) if ood_z_override is not None else self._config.ood_z_threshold
        normalized: dict[str, float] = {}
        zero_var_fields: list[str] = []
        alerts: list[OodAlert] = []

        for name in sorted(window_features.canonical_features):
            raw_val = float(window_features.canonical_features[name])

            # reject non-finite telemetry immediately.
            if not math.isfinite(raw_val):
                alerts.append(
                    OodAlert(
                        station_id=window_features.station_id,
                        feature_name=name,
                        raw_value=str(raw_val),
                        z_score=None,
                        reason="non_finite_metric",
                        threshold_info="must be finite real number",
                    )
                )
                normalized[name] = 0.0
                continue

            # reject physically impossible swap bay/queue telemetry.
            bounds = self._config.physical_bounds.get(name)
            if bounds is not None and not (bounds[0] <= raw_val <= bounds[1]):
                alerts.append(
                    OodAlert(
                        station_id=window_features.station_id,
                        feature_name=name,
                        raw_value=f"{raw_val:.6f}",
                        z_score=None,
                        reason="physical_bound_violation",
                        threshold_info=f"[{bounds[0]}, {bounds[1]}]",
                    )
                )
                normalized[name] = self._clamp_z(
                    self._config.z_clamp_max if raw_val > bounds[1] else self._config.z_clamp_min
                )
                continue

            acc = self._accumulators.get(name)
            state = acc.snapshot() if acc is not None else None

            # guard against single-sample or zero-variance division by zero.
            if (
                state is None
                or state.count < self._config.min_samples_for_std
                or state.variance <= self._config.min_variance_floor
                or state.std <= math.sqrt(self._config.min_variance_floor)
            ):
                zero_var_fields.append(name)
                if state is not None and state.count >= self._config.min_samples_for_std:
                    span = max(1.0, abs(state.mean) * 0.5)
                    deviation = abs(raw_val - state.mean) / span
                    if deviation > z_limit:
                        alerts.append(
                            OodAlert(
                                station_id=window_features.station_id,
                                feature_name=name,
                                raw_value=f"{raw_val:.6f}",
                                z_score=round(deviation, 6),
                                reason="degenerate_distribution_ood",
                                threshold_info=f"mean={state.mean:.4f}, rel_dev>{z_limit}",
                            )
                        )
                normalized[name] = 0.0
                continue

            raw_z = (raw_val - state.mean) / state.std
            if abs(raw_z) > z_limit:
                alerts.append(
                    OodAlert(
                        station_id=window_features.station_id,
                        feature_name=name,
                        raw_value=f"{raw_val:.6f}",
                        z_score=round(raw_z, 6),
                        reason="statistical_z_ood",
                        threshold_info=f"|z|>{z_limit} (mean={state.mean:.4f}, std={state.std:.4f})",
                    )
                )
            normalized[name] = self._clamp_z(raw_z)

        readiness = self._compute_readiness_score(normalized, ood_rejected=bool(alerts))
        return EncodedStationFeatures(
            station_id=window_features.station_id,
            zone_id=window_features.zone_id,
            schema_generation=window_features.schema_generation,
            param_digest=window_features.param_digest,
            raw_features=dict(window_features.canonical_features),
            normalized_features=normalized,
            zero_variance_guarded_fields=tuple(zero_var_fields),
            ood_rejected=bool(alerts),
            ood_alerts=tuple(alerts),
            readiness_score=readiness,
        )

    def _clamp_z(self, z_val: float) -> float:
        if not math.isfinite(z_val):
            return 0.0
        clamped = max(self._config.z_clamp_min, min(self._config.z_clamp_max, z_val))
        return round(clamped, 6)

    @staticmethod
    def _compute_readiness_score(normalized: Mapping[str, float], ood_rejected: bool) -> float:
        """Compute bounded [0, 1] swap guidance readiness score from normalized signals."""
        if ood_rejected:
            return 0.0
        # Higher charged bays and pack SOH improve readiness; longer queue and wait lower it.
        bays_z = normalized.get("full_charged_bays", 0.0)
        soh_z = normalized.get("pack_soh_ratio", 0.0)
        queue_z = normalized.get("queue_length", 0.0)
        wait_z = normalized.get("queue_wait_sec", 0.0)
        logit = (0.45 * bays_z) + (0.15 * soh_z) - (0.35 * queue_z) - (0.40 * wait_z)
        logit = max(-20.0, min(20.0, logit))
        score = 1.0 / (1.0 + math.exp(-logit))
        return round(score, 6)
