"""Deterministic guidance score and batch ordering.

The score is a bounded logistic readiness built from the serving effective metrics,
plus two order-driving dynamics requested by the guidance contract:

* ``queue_length_trend`` — signed first->last queue delta inside the window; a rising
  queue adds congestion risk (negative logit), a falling queue improves it.
* ``bay_pressure_index`` — mean queue / max(1, mean charged bays); pressure above a
  tolerance adds a nonlinear scarcity penalty.

The base readiness is multiplied by the station confidence (tier confidence for
fallback stations, the capped partial confidence for quarantined stations), so an
anomaly-marked station can never carry full confidence into the top of the order.
"""

from __future__ import annotations

import math
from dataclasses import replace
from typing import Mapping

from charging_rec_feats.guidance_ranking.contracts import (
    MODE_NONE,
    MODE_PARTIAL_CONFIDENCE,
    MODE_STATION_FALLBACK,
    GuidanceRankingBatch,
    GuidanceRankingConfig,
    RankedRecommendation,
    ReadingQualityReport,
)
from charging_rec_feats.battery_norm_encoder.contracts import EncodedStationFeatures
from charging_rec_feats.swap_event_window.contracts import StationWindowFeatures
from charging_rec_feats.zone_baseline_backup.contracts import (
    TIER_PARTIAL_REALTIME,
    ResolvedStationFeature,
)

# Safety-net demotion applied only if a caller hands the ranker an anomaly view that
# still claims full confidence. The pipeline entry always routes/caps anomalies first.
ANOMALY_FULL_CONFIDENCE_GUARD_FACTOR = 0.9


def clamp(value: float, low: float, high: float) -> float:
    return max(low, min(high, float(value)))


def sigmoid(logit: float) -> float:
    return 1.0 / (1.0 + math.exp(-logit))


def compute_bay_pressure(effective_metrics: Mapping[str, float]) -> float:
    """Queue-to-charged-bay pressure ratio from the metrics actually served."""
    bays = effective_metrics.get("full_charged_bays")
    queue = effective_metrics.get("queue_length")
    if bays is None or queue is None:
        return 0.0
    bays_val = float(bays)
    queue_val = float(queue)
    if not math.isfinite(bays_val) or not math.isfinite(queue_val):
        return 0.0
    return round(queue_val / max(1.0, bays_val), 6)


def compute_guidance_score(
    effective_metrics: Mapping[str, float],
    queue_trend: float,
    confidence: float,
    config: GuidanceRankingConfig,
) -> tuple[float, dict[str, float]]:
    """Return ``(final_score, factor_breakdown)``; both are finite and bounded."""
    bays = float(effective_metrics.get("full_charged_bays", 5.0))
    queue = float(effective_metrics.get("queue_length", 3.0))
    wait = float(effective_metrics.get("queue_wait_sec", 270.0))
    soh = float(effective_metrics.get("pack_soh_ratio", 0.91))
    cycle = float(effective_metrics.get("swap_cycle_sec", 240.0))

    bays_term = 0.18 * (bays - 4.0)
    queue_term = -0.22 * queue
    wait_term = -0.0025 * (wait - 240.0)
    soh_term = 4.0 * (soh - 0.9)
    cycle_term = -float(config.cycle_logit_coef) * (cycle - 220.0)

    trend_clamped = clamp(
        float(queue_trend),
        -float(config.trend_full_scale_cars),
        float(config.trend_full_scale_cars),
    )
    trend_term = -float(config.trend_logit_coef) * trend_clamped

    pressure = compute_bay_pressure(effective_metrics)
    pressure_excess = max(0.0, pressure - float(config.pressure_tolerance))
    pressure_term = -float(config.pressure_logit_coef) * min(pressure_excess, 2.0)

    logit = clamp(
        bays_term
        + queue_term
        + wait_term
        + soh_term
        + cycle_term
        + trend_term
        + pressure_term,
        -12.0,
        12.0,
    )
    base_readiness = round(sigmoid(logit), 6)
    applied_confidence = clamp(float(confidence), 0.0, 1.0)
    final_score = round(base_readiness * applied_confidence, 6)

    factors = {
        "bays_logit": round(bays_term, 6),
        "queue_logit": round(queue_term, 6),
        "wait_logit": round(wait_term, 6),
        "soh_logit": round(soh_term, 6),
        "cycle_logit": round(cycle_term, 6),
        "queue_trend_raw": round(float(queue_trend), 6),
        "queue_trend_clamped": round(trend_clamped, 6),
        "queue_trend_logit": round(trend_term, 6),
        "bay_pressure_index": pressure,
        "bay_pressure_excess": round(pressure_excess, 6),
        "bay_pressure_logit": round(pressure_term, 6),
        "logit_total": round(logit, 6),
        "base_readiness": base_readiness,
        "confidence_multiplier": round(applied_confidence, 6),
        "guidance_score": final_score,
    }
    return final_score, factors


class GuidanceRanker:
    """Pure deterministic ranker over resolved station features and quality reports."""

    def classify_handling(
        self,
        resolved: ResolvedStationFeature,
        quality: ReadingQualityReport | None,
    ) -> str:
        if resolved.serving_tier == TIER_PARTIAL_REALTIME:
            return MODE_PARTIAL_CONFIDENCE
        reasons = tuple(resolved.fallback_reasons)
        if (
            quality is not None and quality.detected
        ) or "ood_telemetry_rejected" in reasons or any(
            reason.startswith("single_reading_anomaly") for reason in reasons
        ):
            return MODE_STATION_FALLBACK
        return MODE_NONE

    def rank(
        self,
        *,
        resolved_map: Mapping[str, ResolvedStationFeature],
        window_map: Mapping[str, StationWindowFeatures],
        encoded_map: Mapping[str, EncodedStationFeatures],
        quality_map: Mapping[str, ReadingQualityReport],
        config: GuidanceRankingConfig,
    ) -> GuidanceRankingBatch:
        views: list[RankedRecommendation] = []
        guard_actions: list[str] = []

        for station_id in sorted(resolved_map):
            resolved = resolved_map[station_id]
            window = window_map.get(station_id)
            encoded = encoded_map.get(station_id)
            quality = quality_map.get(station_id)
            handling = self.classify_handling(resolved, quality)
            anomalous = handling != MODE_NONE

            if handling == MODE_PARTIAL_CONFIDENCE and quality is not None:
                queue_trend = float(quality.healthy_queue_trend)
            elif window is not None:
                queue_trend = float(window.auxiliary_stats.get("queue_length_trend", 0.0))
            else:
                queue_trend = 0.0

            guidance_score, factors = compute_guidance_score(
                resolved.effective_metrics,
                queue_trend,
                resolved.confidence,
                config,
            )
            pressure = float(factors["bay_pressure_index"])

            guard = {
                "rule": config.rank_guard,
                "anomalous": anomalous,
                "resolved_confidence": round(float(resolved.confidence), 6),
                "below_full_confidence": (not anomalous) or float(resolved.confidence) < 1.0,
                "partial_confidence_cap": float(config.partial_confidence),
                "guard_demoted": False,
            }

            # Structural guard: an anomaly-marked station must never be emitted with
            # full confidence. The entry path already lowers/caps confidence; this is
            # a deterministic backstop for direct ranker callers.
            if (
                anomalous
                and config.require_anomaly_below_full_confidence
                and float(resolved.confidence) >= 1.0
            ):
                guidance_score = round(guidance_score * ANOMALY_FULL_CONFIDENCE_GUARD_FACTOR, 6)
                factors["guidance_score"] = guidance_score
                factors["anomaly_guard_factor"] = ANOMALY_FULL_CONFIDENCE_GUARD_FACTOR
                guard["guard_demoted"] = True
                guard["below_full_confidence"] = False
                guard_actions.append(station_id)

            views.append(
                RankedRecommendation(
                    station_id=station_id,
                    rank=0,
                    guidance_score=guidance_score,
                    queue_trend=queue_trend,
                    bay_pressure_index=pressure,
                    ranking_factors=factors,
                    resolved=resolved,
                    anomaly_handling=handling,
                    rank_guard=guard,
                    quality=quality,
                    encoded=encoded,
                    field_observed_counts=(
                        dict(window.field_observed_counts) if window is not None else {}
                    ),
                )
            )

        # Deterministic order: final guidance score desc, then station id asc.
        views.sort(key=lambda view: (-view.guidance_score, view.station_id))
        ranked = tuple(replace(view, rank=index + 1) for index, view in enumerate(views))
        return GuidanceRankingBatch(views=ranked, config=config, guard_actions=tuple(guard_actions))


__all__ = [
    "ANOMALY_FULL_CONFIDENCE_GUARD_FACTOR",
    "GuidanceRanker",
    "clamp",
    "compute_bay_pressure",
    "compute_guidance_score",
    "sigmoid",
]
