"""Unit tests for M6 edge_cache_validator: generation+param_digest keyed cache gatekeeper."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from charging_rec_feats.core.swap_wal_db import SwapWalStore
from charging_rec_feats.edge_cache_validator import EdgeCacheValidatorService
from charging_rec_feats.station_schema_evolver import StationSchemaEvolverService


class TestEdgeCacheValidator(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = SwapWalStore(Path(self._tmp.name) / "cache.sqlite3")
        self.schema_svc = StationSchemaEvolverService(self.store)
        self.cache_svc = EdgeCacheValidatorService(
            self.store,
            policy={"edge_cache": {"default_ttl_sec": 120, "max_entries": 16, "reject_stale_generation": True}},
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_cold_miss_then_exact_generation_hit(self) -> None:
        snap = self.schema_svc.current_snapshot()
        miss = self.cache_svc.check_cache("ST-01", 1000, 1900, snap, now_ts=1900)
        self.assertEqual(miss.decision, "MISS_ABSENT")
        self.assertTrue(miss.should_recompute)

        self.cache_svc.store_entry(
            "ST-01",
            1000,
            1900,
            snap,
            payload={"station_id": "ST-01", "recommendation_score": 0.83},
            now_ts=1900,
        )
        hit = self.cache_svc.check_cache("ST-01", 1000, 1900, snap, now_ts=1950)
        self.assertTrue(hit.is_hit)
        self.assertFalse(hit.should_recompute)
        self.assertEqual(hit.cached_payload["recommendation_score"], 0.83)

    def test_schema_generation_bump_invalidates_stale_cached_batch(self) -> None:
        """advancing schema generation in WAL must force MISS_STALE_GENERATION, never stale HIT."""
        snap1 = self.schema_svc.current_snapshot()
        self.cache_svc.store_entry(
            "ST-01",
            1000,
            1900,
            snap1,
            payload={"station_id": "ST-01", "schema_generation": 1, "recommendation_score": 0.61},
            now_ts=1900,
        )

        snap2 = self.schema_svc.evolve_generation(
            expected_generation=1,
            schema_version="v2.1",
            operator_params={"window_sec": 900, "ood_z_threshold": 4.0},
            updated_at=1910,
        )
        decision = self.cache_svc.check_cache("ST-01", 1000, 1900, snap2, now_ts=1920)
        self.assertFalse(decision.is_hit)
        self.assertTrue(decision.should_recompute)
        self.assertEqual(decision.decision, "MISS_STALE_GENERATION")
        self.assertEqual(decision.matched_generation, 1)
        self.assertEqual(decision.invalidated_stale_count, 1)

    def test_policy_hash_drift_prevents_silent_cache_reuse(self) -> None:
        """changing window/normalization policy hash for same generation triggers MISS_PARAM_DRIFT."""
        snap = self.schema_svc.current_snapshot()
        self.cache_svc.store_entry(
            "ST-02",
            1000,
            1900,
            snap,
            payload={"station_id": "ST-02", "recommendation_score": 0.72},
            now_ts=1900,
            policy_hash_override="policy_hash_a",
        )
        drift = self.cache_svc.check_cache(
            "ST-02",
            1000,
            1900,
            snap,
            now_ts=1910,
            policy_hash_override="policy_hash_b",
        )
        self.assertEqual(drift.decision, "MISS_PARAM_DRIFT")
        self.assertTrue(drift.should_recompute)
        self.assertEqual(drift.invalidated_stale_count, 1)

    def test_ttl_expiration_returns_miss_expired_and_forces_recompute(self) -> None:
        snap = self.schema_svc.current_snapshot()
        self.cache_svc.store_entry(
            "ST-TTL",
            1000,
            1900,
            snap,
            payload={"station_id": "ST-TTL"},
            now_ts=1900,
            ttl_sec=60,
        )
        expired = self.cache_svc.check_cache("ST-TTL", 1000, 1900, snap, now_ts=1960)
        self.assertEqual(expired.decision, "MISS_EXPIRED")
        self.assertTrue(expired.should_recompute)

    def test_invalidate_for_snapshot_sweeps_all_lagging_entries(self) -> None:
        snap1 = self.schema_svc.current_snapshot()
        for idx in range(3):
            self.cache_svc.store_entry(
                f"ST-{idx}",
                1000,
                1900,
                snap1,
                payload={"station_id": f"ST-{idx}"},
                now_ts=1900,
            )
        snap2 = self.schema_svc.evolve_generation(
            expected_generation=1,
            schema_version="v2.2",
            operator_params={"ood_z_threshold": 3.5},
            updated_at=1915,
        )
        sweep = self.cache_svc.invalidate_for_snapshot(snap2, now_ts=1920)
        self.assertEqual(sweep.invalidated_stale_rows, 3)
        self.assertEqual(sweep.active_rows_remaining, 0)
        self.assertEqual(self.cache_svc.cache_stats()["INVALIDATED"], 3)

    def test_cache_key_binds_window_generation_and_param_digest_distinctly(self) -> None:
        snap1 = self.schema_svc.current_snapshot()
        snap2 = self.schema_svc.evolve_generation(
            expected_generation=1,
            schema_version="v2.1",
            operator_params={"window_sec": 600},
            updated_at=1910,
        )
        k1 = self.cache_svc.check_cache("ST-01", 1000, 1900, snap1, now_ts=1900).cache_key
        k2 = self.cache_svc.check_cache("ST-01", 1000, 1900, snap2, now_ts=1910).cache_key
        k3 = self.cache_svc.check_cache("ST-01", 1300, 1900, snap2, now_ts=1910).cache_key
        self.assertEqual(len({k1, k2, k3}), 3)


if __name__ == "__main__":
    unittest.main()
