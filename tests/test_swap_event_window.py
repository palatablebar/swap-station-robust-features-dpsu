"""Unit tests for M1 swap_event_window: half-open boundaries and batch invariance."""

from __future__ import annotations

import random
import tempfile
import unittest
from pathlib import Path

from charging_rec_feats.core.swap_wal_db import SwapWalStore
from charging_rec_feats.leakage_time_fence import LeakageTimeFenceService
from charging_rec_feats.station_schema_evolver import StationSchemaEvolverService
from charging_rec_feats.swap_event_window import SwapEventWindowService, WindowSpec


class TestSwapEventWindow(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = SwapWalStore(Path(self._tmp.name) / "win.sqlite3")
        self.schema_svc = StationSchemaEvolverService(self.store)
        self.fence_svc = LeakageTimeFenceService()
        self.service = SwapEventWindowService(self.schema_svc, self.fence_svc)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _event(
        self,
        event_id: str,
        station_id: str,
        ts: int,
        bays: float = 10.0,
        queue: float = 2.0,
        wait: float = 180.0,
        zone: str = "zone-chaoyang-cbd",
    ) -> dict[str, object]:
        return {
            "event_id": event_id,
            "station_id": station_id,
            "zone_id": zone,
            "event_ts": ts,
            "label_available_ts": ts,
            "schema_version": "v2",
            "full_charged_bays": bays,
            "queue_length": queue,
            "queue_wait_sec": wait,
            "swap_cycle_sec": 210.0,
            "pack_soh_ratio": 0.94,
            "grid_load_kw": 380.0,
        }

    def test_adjacent_half_open_windows_never_double_count_boundary(self) -> None:
        """boundary event at t=1000 belongs strictly to [1000, 1900), never [100, 1000)."""
        events = [
            self._event("e-left", "ST-01", 999, bays=12.0),
            self._event("e-boundary", "ST-01", 1000, bays=4.0),
            self._event("e-right", "ST-01", 1899, bays=8.0),
            self._event("e-next", "ST-01", 1900, bays=6.0),
        ]
        w1 = WindowSpec(start_ts=100, end_ts=1000)
        w2 = WindowSpec(start_ts=1000, end_ts=1900)
        partitioned = self.service.partition_adjacent_windows(events, [w1, w2])

        self.assertEqual(partitioned[(100, 1000)], ["e-left"])
        self.assertEqual(partitioned[(1000, 1900)], ["e-boundary", "e-right"])
        overlap = set(partitioned[(100, 1000)]) & set(partitioned[(1000, 1900)])
        self.assertEqual(overlap, set())
        self.assertNotIn("e-next", partitioned[(1000, 1900)])

    def test_single_vs_shuffled_batch_assembly_invariance(self) -> None:
        """assembling ST-A alone matches assembling ST-A inside a shuffled multi-station batch."""
        request_ts = 2000
        events = [
            self._event("a1", "ST-A", 1200, bays=11.0, queue=2.0, wait=150.0),
            self._event("a2", "ST-A", 1500, bays=9.0, queue=4.0, wait=310.0),
            self._event("a3", "ST-A", 1800, bays=7.0, queue=6.0, wait=420.0),
            self._event("b1", "ST-B", 1300, bays=2.0, queue=15.0, wait=900.0),
            self._event("b2", "ST-B", 1700, bays=1.0, queue=18.0, wait=1100.0),
            self._event("c1", "ST-C", 1600, bays=16.0, queue=0.0, wait=60.0),
        ]
        single_a = self.service.assemble_single_station(
            station_id="ST-A",
            zone_id="zone-chaoyang-cbd",
            raw_events=[e for e in events if e["station_id"] == "ST-A"],
            request_ts=request_ts,
            window_sec=900,
        )

        shuffled = list(events)
        rng = random.Random(42)
        rng.shuffle(shuffled)
        batch = self.service.assemble_batch(
            station_zones={"ST-A": "zone-chaoyang-cbd", "ST-B": "zone-chaoyang-cbd", "ST-C": "zone-haidian-tech"},
            raw_events=shuffled,
            request_ts=request_ts,
            window_sec=900,
        )
        batch_a = batch.station_features["ST-A"]

        self.assertEqual(single_a.canonical_features, batch_a.canonical_features)
        self.assertEqual(single_a.auxiliary_stats, batch_a.auxiliary_stats)
        self.assertEqual(single_a.feature_fingerprint, batch_a.feature_fingerprint)
        self.assertEqual(single_a.event_count, batch_a.event_count)

    def test_duplicate_event_id_is_deduplicated_idempotently(self) -> None:
        events = [
            self._event("dup-1", "ST-02", 1400, bays=8.0, queue=3.0, wait=240.0),
            self._event("dup-1", "ST-02", 1400, bays=8.0, queue=3.0, wait=240.0),
            self._event("uniq-2", "ST-02", 1600, bays=10.0, queue=1.0, wait=120.0),
        ]
        feat = self.service.assemble_single_station("ST-02", "zone-haidian-tech", events, request_ts=2000, window_sec=900)
        self.assertEqual(feat.event_count, 2)
        self.assertEqual(feat.dedup_dropped_count, 1)
        self.assertAlmostEqual(feat.canonical_features["full_charged_bays"], 9.0, places=6)
        self.assertAlmostEqual(feat.canonical_features["queue_wait_sec"], 180.0, places=6)

    def test_legacy_v1_events_bridged_and_aggregated_accurately(self) -> None:
        legacy_events = [
            {
                "event_id": "leg-1",
                "station_id": "ST-OLD",
                "zone_id": "zone-chaoyang-cbd",
                "event_ts": 1500,
                "label_available_ts": 1510,
                "schema_version": "v1",
                "available_packs": 6.0,
                "waiting_cars": 4.0,
                "avg_wait_min": 5.0,
                "swap_duration_ms": 240000.0,
                "battery_health_pct": 92.0,
                "power_draw_w": 450000.0,
            }
        ]
        feat = self.service.assemble_single_station("ST-OLD", "zone-chaoyang-cbd", legacy_events, request_ts=2000, window_sec=900)
        self.assertEqual(feat.bridged_event_count, 1)
        self.assertAlmostEqual(feat.canonical_features["queue_wait_sec"], 300.0, places=6)
        self.assertAlmostEqual(feat.canonical_features["swap_cycle_sec"], 240.0, places=6)
        self.assertAlmostEqual(feat.canonical_features["pack_soh_ratio"], 0.92, places=6)
        self.assertAlmostEqual(feat.canonical_features["grid_load_kw"], 450.0, places=6)

    def test_auxiliary_queue_trend_and_p90_wait_computed_deterministically(self) -> None:
        events = [
            self._event("t1", "ST-03", 1200, bays=12.0, queue=1.0, wait=100.0),
            self._event("t2", "ST-03", 1400, bays=10.0, queue=3.0, wait=200.0),
            self._event("t3", "ST-03", 1600, bays=8.0, queue=5.0, wait=500.0),
        ]
        feat = self.service.assemble_single_station("ST-03", "zone-chaoyang-cbd", events, request_ts=2000, window_sec=900)
        self.assertAlmostEqual(feat.auxiliary_stats["queue_length_trend"], 4.0, places=6)
        self.assertAlmostEqual(feat.auxiliary_stats["full_charged_bays_min"], 8.0, places=6)
        self.assertAlmostEqual(feat.auxiliary_stats["queue_wait_sec_p90"], 440.0, places=6)

    def test_invalid_window_bounds_raise_value_error(self) -> None:
        with self.assertRaises(ValueError):
            WindowSpec(start_ts=2000, end_ts=2000)
        with self.assertRaises(ValueError):
            WindowSpec(start_ts=2100, end_ts=2000)


if __name__ == "__main__":
    unittest.main()
