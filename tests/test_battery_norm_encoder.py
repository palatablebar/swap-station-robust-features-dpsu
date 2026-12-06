"""Unit tests for M4 battery_norm_encoder: Welford zero-variance guard and OOD alerts."""

from __future__ import annotations

import math
import unittest

from charging_rec_feats.battery_norm_encoder import BatteryNormEncoderService
from charging_rec_feats.swap_event_window.contracts import StationWindowFeatures


def _make_window_features(
    station_id: str,
    bays: float = 10.0,
    queue: float = 2.0,
    wait: float = 180.0,
    cycle: float = 220.0,
    soh: float = 0.94,
    load_kw: float = 400.0,
) -> StationWindowFeatures:
    return StationWindowFeatures(
        station_id=station_id,
        zone_id="zone-chaoyang-cbd",
        window_start=1100,
        window_end=2000,
        schema_generation=1,
        param_digest="digest0000000001",
        event_count=3,
        dedup_dropped_count=0,
        leaked_blocked_count=0,
        bucket_empty=False,
        latest_event_ts=1950,
        canonical_features={
            "full_charged_bays": bays,
            "queue_length": queue,
            "queue_wait_sec": wait,
            "swap_cycle_sec": cycle,
            "pack_soh_ratio": soh,
            "grid_load_kw": load_kw,
        },
    )


class TestBatteryNormEncoder(unittest.TestCase):
    def test_zero_variance_constant_stream_never_divides_by_zero(self) -> None:
        """identical constant observations (variance == 0) output finite 0.0 z-scores."""
        service = BatteryNormEncoderService()
        service.fit_reference(
            [
                {
                    "full_charged_bays": 10.0,
                    "queue_length": 0.0,
                    "queue_wait_sec": 120.0,
                    "swap_cycle_sec": 210.0,
                    "pack_soh_ratio": 0.94,
                    "grid_load_kw": 350.0,
                }
                for _ in range(5)
            ]
        )
        encoded = service.encode_station(
            _make_window_features("ST-CONST", bays=10.0, queue=0.0, wait=120.0, cycle=210.0, soh=0.94, load_kw=350.0)
        )
        self.assertFalse(encoded.ood_rejected)
        self.assertIn("full_charged_bays", encoded.zero_variance_guarded_fields)
        self.assertIn("queue_length", encoded.zero_variance_guarded_fields)
        self.assertTrue(all(math.isfinite(v) and v == 0.0 for v in encoded.normalized_features.values()))

    def test_single_sample_reference_guarded_safely(self) -> None:
        """single reference sample (count < 2) guards standard deviation safely."""
        service = BatteryNormEncoderService()
        service.fit_reference([{"full_charged_bays": 8.0, "queue_length": 1.0}])
        encoded = service.encode_station(_make_window_features("ST-ONE", bays=8.0, queue=1.0))
        self.assertIn("full_charged_bays", encoded.zero_variance_guarded_fields)
        self.assertEqual(encoded.normalized_features["full_charged_bays"], 0.0)

    def test_physical_impossibility_sensor_glitch_rejected_with_alerts(self) -> None:
        """negative bays or 98000s wait time triggers physical_bound_violation OOD rejection."""
        service = BatteryNormEncoderService()
        service.fit_reference(
            [
                {"full_charged_bays": 10.0, "queue_length": 2.0, "queue_wait_sec": 180.0, "swap_cycle_sec": 210.0, "pack_soh_ratio": 0.94, "grid_load_kw": 380.0},
                {"full_charged_bays": 8.0, "queue_length": 4.0, "queue_wait_sec": 300.0, "swap_cycle_sec": 230.0, "pack_soh_ratio": 0.92, "grid_load_kw": 440.0},
            ]
        )
        glitch = _make_window_features("ST-GLITCH", bays=-3.0, queue=200.0, wait=98000.0, soh=1.35)
        encoded = service.encode_station(glitch)
        self.assertTrue(encoded.ood_rejected)
        self.assertEqual(encoded.readiness_score, 0.0)
        flagged = {a.feature_name: a.reason for a in encoded.ood_alerts}
        self.assertEqual(flagged["full_charged_bays"], "physical_bound_violation")
        self.assertEqual(flagged["queue_wait_sec"], "physical_bound_violation")
        self.assertEqual(flagged["pack_soh_ratio"], "physical_bound_violation")
        self.assertTrue(all(math.isfinite(v) for v in encoded.normalized_features.values()))

    def test_non_finite_nan_and_inf_metrics_are_rejected(self) -> None:
        """NaN and +Inf inputs are caught cleanly without propagating non-finite z-scores."""
        service = BatteryNormEncoderService()
        bad = _make_window_features("ST-NAN", bays=float("nan"), wait=float("inf"))
        encoded = service.encode_station(bad)
        self.assertTrue(encoded.ood_rejected)
        reasons = {a.feature_name: a.reason for a in encoded.ood_alerts}
        self.assertEqual(reasons["full_charged_bays"], "non_finite_metric")
        self.assertEqual(reasons["queue_wait_sec"], "non_finite_metric")
        self.assertTrue(all(math.isfinite(v) for v in encoded.normalized_features.values()))

    def test_statistical_z_ood_within_physical_bounds_emits_alert_and_clamps(self) -> None:
        """extreme statistical spike (>5 sigma) raises statistical_z_ood and clamps output."""
        service = BatteryNormEncoderService()
        ref = [
            {"full_charged_bays": 10.0 + (i % 2), "queue_length": 2.0 + (i % 2) * 0.5, "queue_wait_sec": 180.0 + (i % 3) * 10.0, "swap_cycle_sec": 215.0 + (i % 2) * 5.0, "pack_soh_ratio": 0.94, "grid_load_kw": 380.0 + i * 5.0}
            for i in range(10)
        ]
        service.fit_reference(ref)
        spike = _make_window_features("ST-SPIKE", bays=10.0, queue=2.0, wait=5000.0)
        encoded = service.encode_station(spike)
        self.assertTrue(encoded.ood_rejected)
        wait_alerts = [a for a in encoded.ood_alerts if a.feature_name == "queue_wait_sec"]
        self.assertEqual(len(wait_alerts), 1)
        self.assertEqual(wait_alerts[0].reason, "statistical_z_ood")
        self.assertLessEqual(encoded.normalized_features["queue_wait_sec"], 6.0)

    def test_readiness_score_ranks_abundant_bays_above_congested_station(self) -> None:
        service = BatteryNormEncoderService()
        service.fit_reference(
            [
                {"full_charged_bays": 12.0, "queue_length": 1.0, "queue_wait_sec": 120.0, "swap_cycle_sec": 205.0, "pack_soh_ratio": 0.95, "grid_load_kw": 340.0},
                {"full_charged_bays": 6.0, "queue_length": 6.0, "queue_wait_sec": 420.0, "swap_cycle_sec": 240.0, "pack_soh_ratio": 0.91, "grid_load_kw": 520.0},
            ]
        )
        fast = service.encode_station(_make_window_features("ST-FAST", bays=14.0, queue=0.0, wait=90.0))
        busy = service.encode_station(_make_window_features("ST-BUSY", bays=4.0, queue=8.0, wait=520.0))
        self.assertFalse(fast.ood_rejected)
        self.assertFalse(busy.ood_rejected)
        self.assertGreater(fast.readiness_score, busy.readiness_score)


if __name__ == "__main__":
    unittest.main()
