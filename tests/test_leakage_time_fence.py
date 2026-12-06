"""Unit tests for M3 leakage_time_fence: future leakage block and empty bucket safety."""

from __future__ import annotations

import math
import tempfile
import unittest
from pathlib import Path

from charging_rec_feats.core.swap_wal_db import SwapWalStore
from charging_rec_feats.leakage_time_fence import LeakageTimeFenceService
from charging_rec_feats.station_schema_evolver import StationSchemaEvolverService


class TestLeakageTimeFence(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = SwapWalStore(Path(self._tmp.name) / "fence.sqlite3")
        self.schema_svc = StationSchemaEvolverService(self.store)
        self.snapshot = self.schema_svc.current_snapshot()
        self.fence_svc = LeakageTimeFenceService()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _bridged(self, event_id: str, station_id: str, event_ts: int, label_ts: int | None = None):
        return self.schema_svc.bridge_event(
            {
                "event_id": event_id,
                "station_id": station_id,
                "zone_id": "zone-chaoyang-cbd",
                "event_ts": event_ts,
                "label_available_ts": event_ts if label_ts is None else label_ts,
                "full_charged_bays": 9.0,
                "queue_length": 3.0,
                "queue_wait_sec": 220.0,
            },
            snapshot=self.snapshot,
        )

    def test_blocks_future_event_and_exact_decision_boundary(self) -> None:
        """events with event_ts >= decision_ts are strictly blocked and logged as violations."""
        decision_ts = 2000
        records = [
            self._bridged("ok-1", "ST-01", 1500),
            self._bridged("boundary-eq", "ST-01", 2000),
            self._bridged("future-1", "ST-01", 2060),
        ]
        slc = self.fence_svc.fence_station("ST-01", "zone-chaoyang-cbd", records, 1100, decision_ts, self.snapshot)
        self.assertEqual([r.event_id for r in slc.admitted_events], ["ok-1"])
        self.assertEqual(slc.leaked_blocked_count, 2)
        reasons = {v.event_id: v.reason for v in slc.violations}
        self.assertEqual(reasons["boundary-eq"], "boundary_equal_event")
        self.assertEqual(reasons["future-1"], "future_event_ts")
        self.assertTrue(self.fence_svc.assert_zero_leakage(slc, self.snapshot))

    def test_blocks_retroactive_future_label_available_ts(self) -> None:
        """past event whose actual wait-time label arrived after decision_ts must be blocked."""
        decision_ts = 2000
        records = [
            self._bridged("retro-leak", "ST-01", event_ts=1950, label_ts=2080),
            self._bridged("timely-ok", "ST-01", event_ts=1900, label_ts=1990),
        ]
        slc = self.fence_svc.fence_station("ST-01", "zone-chaoyang-cbd", records, 1100, decision_ts, self.snapshot)
        self.assertEqual([r.event_id for r in slc.admitted_events], ["timely-ok"])
        self.assertEqual(slc.violations[0].reason, "future_label_available_ts")
        self.assertEqual(slc.violations[0].future_delta_sec, 80)

    def test_empty_bucket_returns_finite_defaults_without_zero_division(self) -> None:
        """empty event bucket sets bucket_empty=True with finite defaults and safe average."""
        slc = self.fence_svc.fence_station("ST-EMPTY", "zone-haidian-tech", [], 1100, 2000, self.snapshot)
        self.assertTrue(slc.bucket_empty)
        self.assertEqual(slc.admitted_count, 0)
        self.assertTrue(all(math.isfinite(v) for v in slc.safe_empty_defaults.values()))
        self.assertEqual(self.fence_svc.safe_bucket_average([], self.snapshot, default=180.0), 180.0)
        self.assertEqual(
            self.fence_svc.safe_bucket_average([float("nan"), float("inf")], self.snapshot, default=5.0),
            5.0,
        )

    def test_stale_events_before_window_start_counted_separately_from_leakage(self) -> None:
        records = [
            self._bridged("too-old", "ST-01", 900),
            self._bridged("valid-in", "ST-01", 1500),
        ]
        slc = self.fence_svc.fence_station("ST-01", "zone-chaoyang-cbd", records, 1100, 2000, self.snapshot)
        self.assertEqual(slc.dropped_stale_count, 1)
        self.assertEqual(slc.leaked_blocked_count, 0)
        self.assertEqual(slc.admitted_count, 1)

    def test_batch_fencing_propagates_schema_generation_and_identifies_empty_stations(self) -> None:
        evolved = self.schema_svc.evolve_generation(
            expected_generation=1,
            schema_version="v2.1",
            operator_params={"window_sec": 600},
            updated_at=2000,
        )
        records = [
            self._bridged("e1", "ST-ACTIVE", 1700),
            self._bridged("e2-future", "ST-ONLY-FUTURE", 2100),
        ]
        report = self.fence_svc.fence_batch(
            station_zones={"ST-ACTIVE": "zone-chaoyang-cbd", "ST-ONLY-FUTURE": "zone-haidian-tech"},
            events=records,
            window_start=1400,
            decision_ts=2000,
            snapshot=evolved,
        )
        self.assertEqual(report.schema_generation, 2)
        self.assertEqual(report.param_digest, evolved.param_digest)
        self.assertEqual(report.empty_station_ids, ("ST-ONLY-FUTURE",))
        self.assertEqual(report.total_leaked_blocked, 1)

    def test_invalid_window_start_ge_decision_ts_raises(self) -> None:
        with self.assertRaises(ValueError):
            self.fence_svc.fence_station("ST-01", "zone-chaoyang-cbd", [], 2000, 2000, self.snapshot)


if __name__ == "__main__":
    unittest.main()
