"""Unit tests for M5 zone_baseline_backup: multi-tier cold-start and offline fallback."""

from __future__ import annotations

import unittest

from charging_rec_feats.battery_norm_encoder.contracts import EncodedStationFeatures
from charging_rec_feats.station_schema_evolver.contracts import SchemaGenerationSnapshot
from charging_rec_feats.swap_event_window.contracts import StationWindowFeatures
from charging_rec_feats.zone_baseline_backup import (
    StationHealthContext,
    ZoneBaselineBackupService,
    ZoneBaselineProfile,
)


def _snapshot(gen: int = 2, digest: str = "abcdef0123456789") -> SchemaGenerationSnapshot:
    return SchemaGenerationSnapshot(
        generation=gen,
        schema_version="v2.1",
        param_digest=digest,
        operator_params={"window_sec": 900},
        bridge_rules=(),
        updated_by="test",
        updated_at=1764842000,
    )


def _win(
    station_id: str,
    zone_id: str,
    bucket_empty: bool = False,
    latest_ts: int | None = 1764842350,
    gen: int = 2,
) -> StationWindowFeatures:
    return StationWindowFeatures(
        station_id=station_id,
        zone_id=zone_id,
        window_start=1764841500,
        window_end=1764842400,
        schema_generation=gen,
        param_digest="abcdef0123456789",
        event_count=0 if bucket_empty else 3,
        dedup_dropped_count=0,
        leaked_blocked_count=0,
        bucket_empty=bucket_empty,
        latest_event_ts=latest_ts,
        canonical_features={
            "full_charged_bays": 11.0,
            "queue_length": 2.0,
            "queue_wait_sec": 170.0,
            "swap_cycle_sec": 215.0,
            "pack_soh_ratio": 0.94,
            "grid_load_kw": 390.0,
        },
    )


def _enc(station_id: str, zone_id: str, ood_rejected: bool = False, readiness: float = 0.78) -> EncodedStationFeatures:
    return EncodedStationFeatures(
        station_id=station_id,
        zone_id=zone_id,
        schema_generation=2,
        param_digest="abcdef0123456789",
        raw_features={"full_charged_bays": 11.0, "queue_length": 2.0, "queue_wait_sec": 170.0},
        normalized_features={"full_charged_bays": 0.6, "queue_length": -0.4, "queue_wait_sec": -0.5},
        zero_variance_guarded_fields=(),
        ood_rejected=ood_rejected,
        ood_alerts=(),
        readiness_score=0.0 if ood_rejected else readiness,
    )


class TestZoneBaselineBackup(unittest.TestCase):
    def setUp(self) -> None:
        self.request_ts = 1764842400  # 2025-12-04 18:00:00 +08:00 (Thursday weekday, hour 18)
        self.service = ZoneBaselineBackupService(
            profiles=[
                ZoneBaselineProfile(
                    zone_id="zone-chaoyang-cbd",
                    hour_slot=18,
                    day_type="weekday",
                    sample_stations=12,
                    metrics={
                        "full_charged_bays": 7.5,
                        "queue_length": 4.0,
                        "queue_wait_sec": 300.0,
                        "swap_cycle_sec": 225.0,
                        "pack_soh_ratio": 0.93,
                        "grid_load_kw": 470.0,
                    },
                ),
                ZoneBaselineProfile(
                    zone_id="zone-nanshan-hi-tech",
                    hour_slot=None,
                    day_type="all",
                    sample_stations=8,
                    metrics={
                        "full_charged_bays": 10.0,
                        "queue_length": 2.0,
                        "queue_wait_sec": 195.0,
                        "swap_cycle_sec": 220.0,
                        "pack_soh_ratio": 0.94,
                        "grid_load_kw": 410.0,
                    },
                ),
            ]
        )

    def test_healthy_station_serves_l0_realtime_with_full_confidence(self) -> None:
        snap = _snapshot(gen=2)
        resolved = self.service.resolve_station(
            _win("ST-OK", "zone-chaoyang-cbd"),
            _enc("ST-OK", "zone-chaoyang-cbd", readiness=0.81),
            snap,
            request_ts=self.request_ts,
        )
        self.assertEqual(resolved.serving_tier, "L0_REALTIME")
        self.assertFalse(resolved.used_fallback)
        self.assertEqual(resolved.confidence, 1.0)
        self.assertEqual(resolved.schema_generation, 2)
        self.assertAlmostEqual(resolved.recommendation_score, 0.81, places=6)

    def test_offline_station_with_recent_snapshot_uses_l1_station_recent(self) -> None:
        health = StationHealthContext(
            station_id="ST-OFF",
            zone_id="zone-chaoyang-cbd",
            is_offline=True,
            last_heartbeat_ts=self.request_ts - 1200,
            recent_healthy_metrics={
                "full_charged_bays": 9.0,
                "queue_length": 2.0,
                "queue_wait_sec": 200.0,
                "swap_cycle_sec": 220.0,
                "pack_soh_ratio": 0.93,
                "grid_load_kw": 380.0,
            },
        )
        resolved = self.service.resolve_station(
            _win("ST-OFF", "zone-chaoyang-cbd", bucket_empty=True, latest_ts=None),
            _enc("ST-OFF", "zone-chaoyang-cbd"),
            _snapshot(gen=3),
            request_ts=self.request_ts,
            health=health,
        )
        self.assertEqual(resolved.serving_tier, "L1_STATION_RECENT")
        self.assertTrue(resolved.used_fallback)
        self.assertIn("station_offline", resolved.fallback_reasons)
        self.assertIn("stale_heartbeat", resolved.fallback_reasons)
        self.assertEqual(resolved.schema_generation, 3)
        self.assertEqual(resolved.effective_metrics["full_charged_bays"], 9.0)

    def test_new_station_cold_start_skips_l1_and_uses_l2_zone_timeslot(self) -> None:
        health = StationHealthContext(
            station_id="ST-NEW",
            zone_id="zone-chaoyang-cbd",
            is_new_station=True,
            recent_healthy_metrics={"full_charged_bays": 99.0},
        )
        resolved = self.service.resolve_station(
            _win("ST-NEW", "zone-chaoyang-cbd", bucket_empty=True, latest_ts=None),
            _enc("ST-NEW", "zone-chaoyang-cbd"),
            _snapshot(gen=2),
            request_ts=self.request_ts,
            health=health,
        )
        self.assertEqual(resolved.serving_tier, "L2_ZONE_TIMESLOT")
        self.assertIn("new_station_cold_start", resolved.fallback_reasons)
        self.assertEqual(resolved.effective_metrics["full_charged_bays"], 7.5)
        self.assertIn("zone_slot:zone-chaoyang-cbd:h18:weekday:g2", resolved.baseline_source_tag)

    def test_ood_rejected_station_falls_back_to_l3_zone_allday_when_slot_absent(self) -> None:
        resolved = self.service.resolve_station(
            _win("ST-NS-OOD", "zone-nanshan-hi-tech"),
            _enc("ST-NS-OOD", "zone-nanshan-hi-tech", ood_rejected=True),
            _snapshot(gen=4),
            request_ts=self.request_ts,
        )
        self.assertEqual(resolved.serving_tier, "L3_ZONE_ALLDAY")
        self.assertTrue(resolved.used_fallback)
        self.assertIn("ood_telemetry_rejected", resolved.fallback_reasons)
        self.assertEqual(resolved.effective_metrics["full_charged_bays"], 10.0)
        self.assertIn(":g4", resolved.baseline_source_tag)

    def test_unknown_zone_cascades_to_l4_city_conservative_baseline(self) -> None:
        resolved = self.service.resolve_station(
            _win("ST-FAR", "zone-unknown-suburb", bucket_empty=True, latest_ts=None),
            _enc("ST-FAR", "zone-unknown-suburb"),
            _snapshot(gen=2),
            request_ts=self.request_ts,
        )
        self.assertEqual(resolved.serving_tier, "L4_CITY_CONSERVATIVE")
        self.assertEqual(resolved.confidence, 0.35)
        self.assertEqual(resolved.effective_metrics["full_charged_bays"], 5.0)
        self.assertGreater(resolved.recommendation_score, 0.0)

    def test_adjacent_hour_slot_matches_l2_when_exact_hour_missing(self) -> None:
        # 19:00 +08:00 is +1 hour from registered 18:00 weekday slot.
        next_hour_ts = self.request_ts + 3600
        resolved = self.service.resolve_station(
            _win("ST-ADJ", "zone-chaoyang-cbd", bucket_empty=True, latest_ts=None),
            _enc("ST-ADJ", "zone-chaoyang-cbd"),
            _snapshot(gen=2),
            request_ts=next_hour_ts,
        )
        self.assertEqual(resolved.serving_tier, "L2_ZONE_TIMESLOT")
        self.assertIn("zone_slot_adj:zone-chaoyang-cbd:h18:weekday", resolved.baseline_source_tag)


if __name__ == "__main__":
    unittest.main()
