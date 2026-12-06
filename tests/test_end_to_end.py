"""End-to-end tests: CLI, stdlib HTTP server, WAL generation propagation, dirty data, and anti-naive counterexamples."""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from charging_rec_feats import PROJECT_ROOT, SwapFeaturePipeline
from charging_rec_feats.cli import run_cli
from charging_rec_feats.server import create_server


def _http_json(url: str, method: str = "GET", body: dict | None = None) -> tuple[int, dict]:
    data = None if body is None else json.dumps(body).encode("utf-8")
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


class TestEndToEndPipeline(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)
        self.normal_path = PROJECT_ROOT / "sample_data" / "swap_station_events_normal.json"
        self.degraded_path = PROJECT_ROOT / "sample_data" / "swap_station_events_degraded.json"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_cli_demo_and_degraded_return_valid_reconciled_json(self) -> None:
        code_norm, out_norm = run_cli(["demo"])
        self.assertEqual(code_norm, 0)
        self.assertTrue(out_norm["reconciliation"]["reconciled_ok"])
        self.assertEqual(out_norm["reconciliation"]["leaked_events_blocked"], 1)
        self.assertTrue(out_norm["lineage"]["export_verified"])

        code_deg, out_deg = run_cli(["degraded"])
        self.assertEqual(code_deg, 0)
        self.assertTrue(out_deg["reconciliation"]["reconciled_ok"])
        self.assertGreaterEqual(out_deg["reconciliation"]["leaked_events_blocked"], 2)
        self.assertGreaterEqual(out_deg["reconciliation"]["ood_rejected_count"], 1)
        self.assertGreaterEqual(out_deg["reconciliation"]["fallback_count"], 4)
        tiers = {item["station_id"]: item["serving_tier"] for item in out_deg["recommendations"]}
        self.assertEqual(tiers["ST-CY-LEAK"], "L0_REALTIME")
        self.assertEqual(tiers["ST-HD-OFFLINE"], "L1_STATION_RECENT")
        self.assertEqual(tiers["ST-CY-GLITCH"], "L2_ZONE_TIMESLOT")
        self.assertEqual(tiers["ST-NS-EMPTY"], "L3_ZONE_ALLDAY")
        self.assertEqual(tiers["ST-SUBURB-COLD"], "L4_CITY_CONSERVATIVE")

    def test_cli_evolve_schema_and_cas_conflict_exit_code(self) -> None:
        db = str(self.tmp_dir / "cli_wal.sqlite3")
        code1, res1 = run_cli(
            [
                "--db-path",
                db,
                "evolve-schema",
                "--expected-generation",
                "1",
                "--schema-version",
                "v2.1",
                "--window-sec",
                "600",
                "--ood-z-threshold",
                "4.5",
            ]
        )
        self.assertEqual(code1, 0)
        self.assertEqual(res1["snapshot"]["generation"], 2)

        # Stale caller with expected_generation=1 must fail with exit code 2.
        code_conflict, res_conflict = run_cli(
            [
                "--db-path",
                db,
                "evolve-schema",
                "--expected-generation",
                "1",
                "--schema-version",
                "v2.1-stale",
            ]
        )
        self.assertEqual(code_conflict, 2)
        self.assertEqual(res_conflict["error"], "optimistic_lock_conflict")

    def test_wal_generation_propagation_across_fence_cache_fallback_and_journal(self) -> None:
        """Verify M2 WAL evolution propagates cleanly into M3 fence, M6 cache invalidation, M5 fallback, and M7 journal."""
        db = self.tmp_dir / "prop.sqlite3"
        export_dir = self.tmp_dir / "exports"
        payload = json.loads(self.normal_path.read_text(encoding="utf-8"))

        pipeline = SwapFeaturePipeline(db_path=db, export_dir=export_dir)
        run1 = pipeline.build_feature_batch(payload, use_cache=True, export=True)
        self.assertEqual(run1["schema"]["generation"], 1)
        self.assertEqual(run1["reconciliation"]["cache_hits"], 0)

        # Second call under same generation hits edge cache cleanly.
        run2 = pipeline.build_feature_batch(payload, use_cache=True, export=False)
        self.assertEqual(run2["reconciliation"]["cache_hits"], 5)

        # Evolve operator generation in WAL ( + ): cache must be invalidated & recomputed at gen 2.
        evolved = pipeline.evolve_schema(
            expected_generation=1,
            schema_version="v2.1",
            operator_params={"window_sec": 900, "ood_z_threshold": 4.2},
            change_note="tighten ood limit",
            now_ts=1764842405,
        )
        self.assertEqual(evolved["snapshot"]["generation"], 2)
        self.assertEqual(evolved["cache_sweep"]["invalidated_stale_rows"], 5)

        run3 = pipeline.build_feature_batch(payload, use_cache=True, export=True)
        self.assertEqual(run3["schema"]["generation"], 2)
        self.assertEqual(run3["reconciliation"]["cache_hits"], 0)
        self.assertTrue(run3["reconciliation"]["reconciled_ok"])
        new_station = next(r for r in run3["recommendations"] if r["station_id"] == "ST-CY-NEW05")
        self.assertEqual(new_station["schema_generation"], 2)
        self.assertIn(":g2", new_station["baseline_source_tag"])
        verified, _ = pipeline.journal_service.verify_export(payload["batch_id"])
        self.assertTrue(verified)

    def test_anti_naive_future_leakage_counterexample_preserves_historical_ranking(self) -> None:
        """Anti-naive counterexample: future congestion must NOT flip past station recommendation."""
        payload = {
            "batch_id": "counterexample-leak-01",
            "request_ts": 1764842400,
            "window_sec": 900,
            "stations": [
                {"station_id": "ST-GOOD-NOW", "zone_id": "zone-chaoyang-cbd", "last_heartbeat_ts": 1764842350},
                {"station_id": "ST-MEDIOCRE", "zone_id": "zone-chaoyang-cbd", "last_heartbeat_ts": 1764842350},
            ],
            "reference_history": [
                {"full_charged_bays": 12.0, "queue_length": 1.0, "queue_wait_sec": 120.0, "swap_cycle_sec": 210.0, "pack_soh_ratio": 0.95, "grid_load_kw": 350.0},
                {"full_charged_bays": 6.0, "queue_length": 5.0, "queue_wait_sec": 360.0, "swap_cycle_sec": 230.0, "pack_soh_ratio": 0.92, "grid_load_kw": 480.0},
            ],
            "events": [
                {
                    "event_id": "good-past",
                    "station_id": "ST-GOOD-NOW",
                    "zone_id": "zone-chaoyang-cbd",
                    "event_ts": 1764842100,
                    "label_available_ts": 1764842120,
                    "full_charged_bays": 14.0,
                    "queue_length": 0.0,
                    "queue_wait_sec": 80.0,
                    "swap_cycle_sec": 200.0,
                    "pack_soh_ratio": 0.96,
                    "grid_load_kw": 300.0,
                },
                {
                    "event_id": "good-future-crash",
                    "station_id": "ST-GOOD-NOW",
                    "zone_id": "zone-chaoyang-cbd",
                    "event_ts": 1764842460,
                    "label_available_ts": 1764842480,
                    "full_charged_bays": 0.0,
                    "queue_length": 25.0,
                    "queue_wait_sec": 2400.0,
                    "swap_cycle_sec": 260.0,
                    "pack_soh_ratio": 0.88,
                    "grid_load_kw": 820.0,
                },
                {
                    "event_id": "med-past",
                    "station_id": "ST-MEDIOCRE",
                    "zone_id": "zone-chaoyang-cbd",
                    "event_ts": 1764842100,
                    "label_available_ts": 1764842120,
                    "full_charged_bays": 6.0,
                    "queue_length": 5.0,
                    "queue_wait_sec": 400.0,
                    "swap_cycle_sec": 230.0,
                    "pack_soh_ratio": 0.92,
                    "grid_load_kw": 490.0,
                },
            ],
        }
        pipeline = SwapFeaturePipeline(db_path=self.tmp_dir / "anti_naive.sqlite3")
        result = pipeline.build_feature_batch(payload, use_cache=False, export=False)
        self.assertEqual(result["reconciliation"]["leaked_events_blocked"], 1)
        # Naive implementation without time fence would average the future crash and rank ST-MEDIOCRE first.
        self.assertEqual(result["recommendations"][0]["station_id"], "ST-GOOD-NOW")

    def test_http_server_ephemeral_port_routes_and_schema_evolution(self) -> None:
        server = create_server(
            host="127.0.0.1",
            port=0,
            db_path=str(self.tmp_dir / "http_wal.sqlite3"),
            export_dir=str(self.tmp_dir / "http_exports"),
        )
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{port}"
        try:
            st_h, health = _http_json(f"{base}/healthz")
            self.assertEqual(st_h, 200)
            self.assertEqual(health["status"], "ok")
            self.assertEqual(health["journal_mode"], "wal")

            st_r, routes = _http_json(f"{base}/routes")
            self.assertEqual(st_r, 200)
            paths = {r["path"] for r in routes["routes"]}
            self.assertIn("/api/features/build", paths)
            self.assertIn("/api/schema/evolve", paths)

            normal_payload = json.loads(self.normal_path.read_text(encoding="utf-8"))
            st_b, built = _http_json(f"{base}/api/features/build", method="POST", body=normal_payload)
            self.assertEqual(st_b, 200)
            self.assertTrue(built["reconciliation"]["reconciled_ok"])

            st_ev, ev_body = _http_json(
                f"{base}/api/schema/evolve",
                method="POST",
                body={
                    "expected_generation": 1,
                    "schema_version": "v2.2",
                    "operator_params": {"window_sec": 600},
                    "change_note": "http test evolve",
                },
            )
            self.assertEqual(st_ev, 200)
            self.assertEqual(ev_body["snapshot"]["generation"], 2)

            # Stale CAS over HTTP returns 409 Conflict.
            st_cf, cf_body = _http_json(
                f"{base}/api/schema/evolve",
                method="POST",
                body={"expected_generation": 1, "schema_version": "v2.2-stale"},
            )
            self.assertEqual(st_cf, 409)
            self.assertEqual(cf_body["error"], "optimistic_lock_conflict")

            st_j, journal = _http_json(f"{base}/api/journal/recent?limit=5")
            self.assertEqual(st_j, 200)
            self.assertGreaterEqual(journal["count"], 1)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_degraded_batch_invariance_under_input_event_reversal(self) -> None:
        """reversing event stream order yields identical recommendations and payload digest."""
        payload = json.loads(self.degraded_path.read_text(encoding="utf-8"))
        reversed_payload = dict(payload)
        reversed_payload["events"] = list(reversed(payload["events"]))

        p1 = SwapFeaturePipeline(db_path=self.tmp_dir / "inv1.sqlite3")
        p2 = SwapFeaturePipeline(db_path=self.tmp_dir / "inv2.sqlite3")
        r1 = p1.build_feature_batch(payload, use_cache=False, export=False)
        r2 = p2.build_feature_batch(reversed_payload, use_cache=False, export=False)

        self.assertEqual(r1["recommendations"], r2["recommendations"])
        self.assertEqual(r1["lineage"]["payload_digest"], r2["lineage"]["payload_digest"])


if __name__ == "__main__":
    unittest.main()
