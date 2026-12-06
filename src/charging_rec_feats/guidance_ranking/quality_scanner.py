"""Reading-level anomaly scan and quarantine for the guidance ranking layer.

The M4 encoder judges the window *mean* vector and can therefore let one extreme
reading average away (or produce a false bound violation on a zero-filled missing
field). This scanner works on the admitted, point-in-time-fenced readings before
scoring: it flags non-finite / physically impossible values per field, quarantines
them, and emits deterministic healthy-only aggregates used by the
``partial_confidence`` adjudication path.
"""

from __future__ import annotations

import math
from typing import Mapping, Sequence

from charging_rec_feats.battery_norm_encoder.contracts import DEFAULT_PHYSICAL_BOUNDS
from charging_rec_feats.guidance_ranking.contracts import (
    GUIDANCE_CANONICAL_FIELDS,
    FieldAnomaly,
    ReadingQualityReport,
)
from charging_rec_feats.station_schema_evolver.contracts import BridgedSwapRecord


class ReadingQualityScanner:
    """Pure per-station scanner; no cross-station state or mutable global stats."""

    def __init__(
        self,
        physical_bounds: Mapping[str, tuple[float, float]] | None = None,
    ) -> None:
        self._bounds: dict[str, tuple[float, float]] = {
            name: tuple(pair) for name, pair in (physical_bounds or DEFAULT_PHYSICAL_BOUNDS).items()
        }

    def scan(
        self,
        station_id: str,
        records: Sequence[BridgedSwapRecord],
    ) -> ReadingQualityReport:
        """Scan chronological admitted records and build quarantined healthy means."""
        anomalies: list[FieldAnomaly] = []
        healthy_values: dict[str, list[float]] = {name: [] for name in GUIDANCE_CANONICAL_FIELDS}
        healthy_counts: dict[str, int] = {name: 0 for name in GUIDANCE_CANONICAL_FIELDS}
        anomalous_ids: list[str] = []
        healthy_reading_count = 0

        for rec in records:
            record_has_healthy_field = False
            record_has_anomaly = False
            for field_name in GUIDANCE_CANONICAL_FIELDS:
                if field_name not in rec.metrics:
                    continue
                raw = rec.metrics[field_name]
                anomaly = self._classify(rec, field_name, raw)
                if anomaly is not None:
                    anomalies.append(anomaly)
                    record_has_anomaly = True
                    continue
                value = float(raw)
                healthy_values[field_name].append(value)
                healthy_counts[field_name] += 1
                record_has_healthy_field = True

            if record_has_anomaly and rec.event_id not in anomalous_ids:
                anomalous_ids.append(rec.event_id)
            if record_has_healthy_field:
                healthy_reading_count += 1

        healthy_means = {
            name: round(sum(values) / len(values), 6)
            for name, values in healthy_values.items()
            if values
        }

        queue_series = healthy_values["queue_length"]
        queue_trend = round(queue_series[-1] - queue_series[0], 6) if len(queue_series) >= 2 else 0.0
        bays_mean = healthy_means.get("full_charged_bays")
        queue_mean = healthy_means.get("queue_length")
        if bays_mean is not None and queue_mean is not None:
            pressure = round(queue_mean / max(1.0, bays_mean), 6)
        else:
            pressure = 0.0

        return ReadingQualityReport(
            station_id=station_id,
            scanned_reading_count=len(records),
            anomalies=tuple(anomalies),
            anomalous_reading_ids=tuple(anomalous_ids),
            healthy_reading_count=healthy_reading_count,
            healthy_field_means=healthy_means,
            healthy_field_counts=healthy_counts,
            healthy_queue_trend=queue_trend,
            healthy_bay_pressure=pressure,
        )

    def _classify(
        self,
        rec: BridgedSwapRecord,
        field_name: str,
        raw: object,
    ) -> FieldAnomaly | None:
        try:
            value = float(raw)  # type: ignore[arg-type]
        except (TypeError, ValueError):
            return FieldAnomaly(
                event_id=rec.event_id,
                event_ts=rec.event_ts,
                field_name=field_name,
                raw_value=str(raw),
                reason="non_numeric_metric",
                threshold_info="must be a real number",
            )
        if not math.isfinite(value):
            return FieldAnomaly(
                event_id=rec.event_id,
                event_ts=rec.event_ts,
                field_name=field_name,
                raw_value=str(raw),
                reason="non_finite_metric",
                threshold_info="must be finite real number",
            )
        bounds = self._bounds.get(field_name)
        if bounds is not None and not (bounds[0] <= value <= bounds[1]):
            return FieldAnomaly(
                event_id=rec.event_id,
                event_ts=rec.event_ts,
                field_name=field_name,
                raw_value=f"{value:.6f}",
                reason="physical_bound_violation",
                threshold_info=f"[{bounds[0]}, {bounds[1]}]",
            )
        return None


__all__ = ["ReadingQualityScanner"]
