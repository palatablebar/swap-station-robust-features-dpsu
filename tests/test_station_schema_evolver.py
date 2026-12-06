"""Unit tests for M2 station_schema_evolver: WAL CAS optimistic lock & lossless bridging."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from charging_rec_feats.core.swap_wal_db import SwapWalStore
from charging_rec_feats.station_schema_evolver import (
    FieldBridgeRule,
    OptimisticLockConflictError,
    StationSchemaEvolverService,
)


class TestStationSchemaEvolver(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "schema.sqlite3"
        self.store = SwapWalStore(self.db_path)
        self.service = StationSchemaEvolverService(self.store)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_bootstrap_initializes_generation_one_in_wal_mode(self) -> None:
        self.assertEqual(self.store.journal_mode(), "wal")
        snap = self.service.current_snapshot()
        self.assertEqual(snap.generation, 1)
        self.assertEqual(snap.schema_version, "v2.0")
        self.assertEqual(len(snap.param_digest), 16)

    def test_optimistic_lock_cas_blocks_stale_concurrent_writer(self) -> None:
        """stale expected_generation must fail with OptimisticLockConflictError without overwriting."""
        snap1 = self.service.current_snapshot()
        snap2 = self.service.evolve_generation(
            expected_generation=snap1.generation,
            schema_version="v2.1",
            operator_params={"window_sec": 600, "ood_z_threshold": 4.5},
            change_note="tighten evening window",
            updated_by="planner-a",
            updated_at=1764842000,
        )
        self.assertEqual(snap2.generation, 2)
        self.assertNotEqual(snap1.param_digest, snap2.param_digest)

        with self.assertRaises(OptimisticLockConflictError) as ctx:
            self.service.evolve_generation(
                expected_generation=1,
                schema_version="v2.1-stale",
                operator_params={"window_sec": 1200},
                updated_by="planner-b",
                updated_at=1764842005,
            )
        self.assertEqual(ctx.exception.expected_generation, 1)
        self.assertEqual(ctx.exception.actual_generation, 2)
        # Ensure WAL state remains strictly at generation 2 with planner-a params intact.
        active = self.service.current_snapshot()
        self.assertEqual(active.generation, 2)
        self.assertEqual(active.operator_params["window_sec"], 600)

    def test_lossless_legacy_field_bridging_preserves_units_and_unknown_tags(self) -> None:
        """legacy v1 fields convert units accurately and unknown tags are never silently dropped."""
        raw = {
            "event_id": "evt-legacy-99",
            "station_id": "ST-LEGACY-1",
            "zone_id": "zone-chaoyang-cbd",
            "event_ts": 1764842100,
            "schema_version": "v1",
            "available_packs": 8,
            "waiting_cars": 3,
            "avg_wait_min": 4.5,
            "swap_duration_ms": 215000,
            "battery_health_pct": 93.5,
            "power_draw_w": 420000,
            "cabinet_firmware": "fw-2.9.0",
            "ambient_temp_c": 14.2,
        }
        bridged = self.service.bridge_event(raw)
        self.assertAlmostEqual(bridged.metrics["full_charged_bays"], 8.0)
        self.assertAlmostEqual(bridged.metrics["queue_length"], 3.0)
        self.assertAlmostEqual(bridged.metrics["queue_wait_sec"], 270.0)
        self.assertAlmostEqual(bridged.metrics["swap_cycle_sec"], 215.0)
        self.assertAlmostEqual(bridged.metrics["pack_soh_ratio"], 0.935)
        self.assertAlmostEqual(bridged.metrics["grid_load_kw"], 420.0)
        self.assertIn("queue_wait_sec", bridged.bridged_fields)
        self.assertEqual(bridged.extra_attributes["cabinet_firmware"], "fw-2.9.0")
        self.assertEqual(bridged.extra_attributes["ambient_temp_c"], 14.2)

    def test_custom_bridge_rule_added_in_new_generation_changes_param_digest(self) -> None:
        snap1 = self.service.current_snapshot()
        custom_rule = FieldBridgeRule("bay_wait_tenths_sec", "queue_wait_sec", 0.1, 0.0, "v3-edge")
        snap2 = self.service.evolve_generation(
            expected_generation=1,
            schema_version="v3.0",
            operator_params={},
            extra_bridge_rules=[custom_rule],
            change_note="add v3-edge bridge rule",
            updated_at=1764842200,
        )
        self.assertNotEqual(snap1.param_digest, snap2.param_digest)
        bridged = self.service.bridge_event(
            {
                "event_id": "evt-v3",
                "station_id": "ST-V3",
                "zone_id": "zone-haidian-tech",
                "event_ts": 1764842210,
                "schema_version": "v3-edge",
                "bay_wait_tenths_sec": 3450,
            },
            snapshot=snap2,
        )
        self.assertAlmostEqual(bridged.metrics["queue_wait_sec"], 345.0)

    def test_canonical_field_takes_precedence_and_shadows_legacy_without_loss(self) -> None:
        raw = {
            "event_id": "evt-dual",
            "station_id": "ST-DUAL",
            "zone_id": "zone-haidian-tech",
            "event_ts": 1764842100,
            "full_charged_bays": 12.0,
            "available_packs": 10.0,
        }
        bridged = self.service.bridge_event(raw)
        self.assertAlmostEqual(bridged.metrics["full_charged_bays"], 12.0)
        self.assertEqual(bridged.extra_attributes["legacy_shadow_available_packs"], 10.0)

    def test_evolution_history_persists_across_service_reinstantiation(self) -> None:
        self.service.evolve_generation(
            expected_generation=1,
            schema_version="v2.1",
            operator_params={"window_sec": 600},
            change_note="first bump",
            updated_at=1764842100,
        )
        reloaded = StationSchemaEvolverService(SwapWalStore(self.db_path))
        self.assertEqual(reloaded.current_snapshot().generation, 2)
        history = reloaded.history()
        self.assertEqual(len(history), 2)
        self.assertEqual([h["generation"] for h in history], [1, 2])


if __name__ == "__main__":
    unittest.main()
