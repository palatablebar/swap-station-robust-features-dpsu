"""Unit tests for M7 swap_feature_journal: WAL lineage audit, atomic JSON export, and reconciliation."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from charging_rec_feats.core.swap_wal_db import SwapWalStore
from charging_rec_feats.edge_cache_validator.contracts import CacheLookupDecision
from charging_rec_feats.leakage_time_fence import LeakageTimeFenceService
from charging_rec_feats.station_schema_evolver import StationSchemaEvolverService
from charging_rec_feats.swap_feature_journal import SwapFeatureJournalService
from charging_rec_feats.zone_baseline_backup.contracts import ResolvedStationFeature


class TestSwapFeatureJournal(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)
        self.store = SwapWalStore(self.tmp_dir / "journal.sqlite3")
        self.schema_svc = StationSchemaEvolverService(self.store)
        self.fence_svc = LeakageTimeFenceService()
        self.journal_svc = SwapFeatureJournalService(self.store)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _resolved(
        self,
        station_id: str,
        gen: int,
        digest: str,
        tier: str = "L0_REALTIME",
        used_fallback: bool = False,
        score: float = 0.75,
    ) -> ResolvedStationFeature:
        return ResolvedStationFeature(
            station_id=station_id,
            zone_id="zone-chaoyang-cbd",
            window_start=1100,
            window_end=2000,
            schema_generation=gen,
            param_digest=digest,
            serving_tier=tier,
            used_fallback=used_fallback,
            fallback_reasons=("empty_time_bucket",) if used_fallback else (),
            confidence=0.72 if used_fallback else 1.0,
            effective_metrics={"full_charged_bays": 9.0, "queue_wait_sec": 210.0},
            normalized_features={"full_charged_bays": 0.4, "queue_wait_sec": -0.2},
            recommendation_score=score,
            baseline_source_tag=f"live:{station_id}:g{gen}",
        )

    def _fence_clean(self, snapshot):
        bridged = self.schema_svc.bridge_batch(
            [
                {
                    "event_id": "e1",
                    "station_id": "ST-01",
                    "zone_id": "zone-chaoyang-cbd",
                    "event_ts": 1500,
                    "label_available_ts": 1520,
                    "full_charged_bays": 9.0,
                },
                {
                    "event_id": "e-future",
                    "station_id": "ST-01",
                    "zone_id": "zone-chaoyang-cbd",
                    "event_ts": 2100,
                    "label_available_ts": 2120,
                    "full_charged_bays": 1.0,
                },
            ],
            snapshot=snapshot,
        )
        return self.fence_svc.fence_batch(
            {"ST-01": "zone-chaoyang-cbd", "ST-02": "zone-chaoyang-cbd"},
            bridged,
            window_start=1100,
            decision_ts=2000,
            snapshot=snapshot,
        )

    def test_reconcile_clean_batch_passes_all_four_checks_and_exports_atomically(self) -> None:
        snap = self.schema_svc.current_snapshot()
        fence = self._fence_clean(snap)
        resolved = {
            "ST-01": self._resolved("ST-01", snap.generation, snap.param_digest, score=0.82),
            "ST-02": self._resolved(
                "ST-02", snap.generation, snap.param_digest, tier="L2_ZONE_TIMESLOT", used_fallback=True, score=0.51
            ),
        }
        cache_decisions = {
            "ST-01": CacheLookupDecision("k1", "ST-01", "MISS_ABSENT", True, snap.generation, snap.param_digest),
            "ST-02": CacheLookupDecision("k2", "ST-02", "HIT", False, snap.generation, snap.param_digest, snap.generation),
        }
        export_dir = self.tmp_dir / "exports"
        rec, report = self.journal_svc.record_reconciled_batch(
            batch_id="lot-ok-01",
            request_ts=2000,
            window_start=1100,
            window_end=2000,
            snapshot=snap,
            fence_report=fence,
            resolved_map=resolved,
            cache_decisions=cache_decisions,
            ood_rejected_station_ids=set(),
            export_dir=export_dir,
            recorded_at=2000,
        )
        self.assertTrue(report.reconciled_ok)
        self.assertTrue(rec.reconciled_ok)
        self.assertEqual(rec.leaked_events_blocked, 1)
        self.assertEqual(rec.fallback_count, 1)
        self.assertEqual(rec.cache_hits, 1)
        self.assertEqual(rec.cache_misses, 1)
        self.assertTrue(Path(rec.export_path).is_file())
        # No stray .tmp files left after atomic os.replace.
        self.assertEqual(list(export_dir.glob("*.tmp")), [])

    def test_verify_export_succeeds_and_detects_tampering(self) -> None:
        snap = self.schema_svc.current_snapshot()
        fence = self._fence_clean(snap)
        resolved = {"ST-01": self._resolved("ST-01", snap.generation, snap.param_digest)}
        rec, _ = self.journal_svc.record_reconciled_batch(
            batch_id="lot-verify-01",
            request_ts=2000,
            window_start=1100,
            window_end=2000,
            snapshot=snap,
            fence_report=fence,
            resolved_map=resolved,
            cache_decisions={},
            ood_rejected_station_ids=set(),
            export_dir=self.tmp_dir / "exports",
            recorded_at=2000,
        )
        ok, _ = self.journal_svc.verify_export("lot-verify-01")
        self.assertTrue(ok)

        # Tamper exported file and confirm digest verification catches it.
        exported = json.loads(Path(rec.export_path).read_text(encoding="utf-8"))
        exported["recommendations"][0]["recommendation_score"] = 0.999999
        Path(rec.export_path).write_text(json.dumps(exported), encoding="utf-8")
        ok_after, msg = self.journal_svc.verify_export("lot-verify-01")
        self.assertFalse(ok_after)
        self.assertIn("digest mismatch", msg)

    def test_reconcile_flags_generation_drift_between_snapshot_and_resolved_feature(self) -> None:
        snap = self.schema_svc.current_snapshot()
        fence = self._fence_clean(snap)
        drifted = {"ST-01": self._resolved("ST-01", gen=99, digest="wrongdigest00000")}
        _, report = self.journal_svc.record_reconciled_batch(
            batch_id="lot-drift",
            request_ts=2000,
            window_start=1100,
            window_end=2000,
            snapshot=snap,
            fence_report=fence,
            resolved_map=drifted,
            cache_decisions={},
            ood_rejected_station_ids=set(),
            recorded_at=2000,
        )
        self.assertFalse(report.reconciled_ok)
        chk = next(c for c in report.checks if c.check_name == "generation_digest_alignment")
        self.assertFalse(chk.passed)

    def test_reconcile_flags_stale_cache_hit_generation_mismatch(self) -> None:
        snap = self.schema_svc.current_snapshot()
        fence = self._fence_clean(snap)
        resolved = {"ST-01": self._resolved("ST-01", snap.generation, snap.param_digest)}
        stale_hit = {
            "ST-01": CacheLookupDecision("k-old", "ST-01", "HIT", False, snap.generation, snap.param_digest, matched_generation=0)
        }
        _, report = self.journal_svc.record_reconciled_batch(
            batch_id="lot-stale-cache",
            request_ts=2000,
            window_start=1100,
            window_end=2000,
            snapshot=snap,
            fence_report=fence,
            resolved_map=resolved,
            cache_decisions=stale_hit,
            ood_rejected_station_ids=set(),
            recorded_at=2000,
        )
        self.assertFalse(report.reconciled_ok)
        chk = next(c for c in report.checks if c.check_name == "cache_generation_integrity")
        self.assertFalse(chk.passed)

    def test_reconcile_flags_non_finite_recommendation_metric(self) -> None:
        snap = self.schema_svc.current_snapshot()
        fence = self._fence_clean(snap)
        bad = self._resolved("ST-01", snap.generation, snap.param_digest, score=float("nan"))
        _, report = self.journal_svc.record_reconciled_batch(
            batch_id="lot-nan",
            request_ts=2000,
            window_start=1100,
            window_end=2000,
            snapshot=snap,
            fence_report=fence,
            resolved_map={"ST-01": bad},
            cache_decisions={},
            ood_rejected_station_ids=set(),
            recorded_at=2000,
        )
        self.assertFalse(report.reconciled_ok)
        chk = next(c for c in report.checks if c.check_name == "finite_output_guarantee")
        self.assertFalse(chk.passed)

    def test_list_recent_batches_returns_wal_persisted_entries_in_reverse_order(self) -> None:
        snap = self.schema_svc.current_snapshot()
        fence = self._fence_clean(snap)
        resolved = {"ST-01": self._resolved("ST-01", snap.generation, snap.param_digest)}
        self.journal_svc.record_reconciled_batch(
            "b-1", 2000, 1100, 2000, snap, fence, resolved, {}, set(), recorded_at=2001
        )
        self.journal_svc.record_reconciled_batch(
            "b-2", 2100, 1200, 2100, snap, fence, resolved, {}, set(), recorded_at=2002
        )
        recent = self.journal_svc.list_recent_batches(limit=5)
        self.assertEqual([r.batch_id for r in recent], ["b-2", "b-1"])


if __name__ == "__main__":
    unittest.main()
