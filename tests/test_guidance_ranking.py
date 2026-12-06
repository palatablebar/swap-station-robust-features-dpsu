"""Tests for M8 guidance ranking: missing-field preservation, entry-adjudicated
single-anomaly handling (whole-station fallback vs reduced-confidence partial
ranking), anomaly rank guard, and queue-trend / bay-pressure order visibility."""

from __future__ import annotations

import copy
import json
import tempfile
import unittest
from pathlib import Path

from charging_rec_feats import PROJECT_ROOT, SwapFeaturePipeline
from charging_rec_feats.cli import run_cli
from charging_rec_feats.guidance_ranking import (
    ANOMALY_MODE_PARTIAL_CONFIDENCE,
    ANOMALY_MODE_STATION_FALLBACK,
    GuidanceRankingConfig,
    GuidanceRankingService,
    ReadingQualityScanner,
    compute_guidance_score,
    normalize_anomaly_mode,
)
from charging_rec_feats.guidance_ranking.contracts import FieldAnomaly, ReadingQualityReport
from charging_rec_feats.guidance_ranking.ranker import GuidanceRanker
from charging_rec_feats.leakage_time_fence import LeakageTimeFenceService
from charging_rec_feats.station_schema_evolver import StationSchemaEvolverService
from charging_rec_feats.swap_event_window import SwapEventWindowService
from charging_rec_feats.swap_event_window.contracts import StationWindowFeatures
from charging_rec_feats.zone_baseline_backup.contracts import ResolvedStationFeature

REQUEST_TS = 1764842400  # 2025-12-04 18:00 +08:00 Thursday, zone-chaoyang-cbd h18 profile
WINDOW_SEC = 900
ZONE = "zone-chaoyang-cbd"
GUIDANCE_SAMPLE = PROJECT_ROOT / "sample_data" / "swap_station_events_guidance.json"


def _event(
    event_id: str,
    station_id: str,
    ts: int,
    *,
    bays: float | None = 14.0,
    queue: float | None = 2.0,
    wait: float | None = 180.0,
    cycle: float | None = 220.0,
    soh: float | None = 0.94,
    load: float | None = 400.0,
) -> dict:
    """Build a v2 event; ``None`` omits the canonical field (true missing report)."""
    event: dict = {
        "event_id": event_id,
        "station_id": station_id,
        "zone_id": ZONE,
        "event_ts": ts,
        "label_available_ts": ts + 30,
        "schema_version": "v2",
    }
    for key, value in (
        ("full_charged_bays", bays),
        ("queue_length", queue),
        ("queue_wait_sec", wait),
        ("swap_cycle_sec", cycle),
        ("pack_soh_ratio", soh),
        ("grid_load_kw", load),
    ):
        if value is not None:
            event[key] = value
    return event


def _reference_history() -> list[dict]:
    return [
        {"full_charged_bays": 12.0, "queue_length": 2.0, "queue_wait_sec": 160.0,
         "swap_cycle_sec": 210.0, "pack_soh_ratio": 0.94, "grid_load_kw": 360.0},
        {"full_charged_bays": 8.0, "queue_length": 4.0, "queue_wait_sec": 320.0,
         "swap_cycle_sec": 235.0, "pack_soh_ratio": 0.92, "grid_load_kw": 470.0},
        {"full_charged_bays": 10.0, "queue_length": 1.0, "queue_wait_sec": 110.0,
         "swap_cycle_sec": 200.0, "pack_soh_ratio": 0.95, "grid_load_kw": 320.0},
        {"full_charged_bays": 6.0, "queue_length": 6.0, "queue_wait_sec": 450.0,
         "swap_cycle_sec": 250.0, "pack_soh_ratio": 0.91, "grid_load_kw": 520.0},
    ]


def _single_anomaly_payload(mode_hint: str | None = None) -> dict:
    """Clean excellent station vs one station with a single glitch reading (queue=240)."""
    payload: dict = {
        "batch_id": "guidance-unit-counterexample",
        "request_ts": REQUEST_TS,
        "window_sec": WINDOW_SEC,
        "reference_history": _reference_history(),
        "stations": [
            {"station_id": "ST-CLEAN-A", "zone_id": ZONE, "last_heartbeat_ts": REQUEST_TS - 40},
            {"station_id": "ST-GLITCH-ONE", "zone_id": ZONE, "last_heartbeat_ts": REQUEST_TS - 60},
        ],
        "events": [
            _event("clean-1", "ST-CLEAN-A", 1764841600, bays=16.0, queue=0.0, wait=70.0, cycle=195.0, soh=0.97, load=300.0),
            _event("clean-2", "ST-CLEAN-A", 1764841900, bays=15.0, queue=1.0, wait=80.0, cycle=198.0, soh=0.965, load=310.0),
            _event("clean-3", "ST-CLEAN-A", 1764842200, bays=15.0, queue=0.0, wait=75.0, cycle=196.0, soh=0.97, load=305.0),
            _event("glitch-good-1", "ST-GLITCH-ONE", 1764841600, bays=15.0, queue=1.0, wait=90.0, cycle=205.0, soh=0.96, load=320.0),
            _event("glitch-bad", "ST-GLITCH-ONE", 1764841900, bays=14.0, queue=240.0, wait=120.0, cycle=205.0, soh=0.96, load=320.0),
            _event("glitch-good-3", "ST-GLITCH-ONE", 1764842200, bays=14.0, queue=2.0, wait=100.0, cycle=205.0, soh=0.96, load=320.0),
        ],
    }
    if mode_hint is not None:
        payload["anomaly_mode"] = mode_hint
    return payload


class TestMissingFieldMask(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)
        from charging_rec_feats.core.swap_wal_db import SwapWalStore

        self.store = SwapWalStore(self.tmp_dir / "mask.sqlite3")
        self.schema_svc = StationSchemaEvolverService(self.store)
        self.fence_svc = LeakageTimeFenceService()
        self.window_svc = SwapEventWindowService(self.schema_svc, self.fence_svc)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_aggregator_marks_missing_field_instead_of_zero_fill(self) -> None:
        events = [
            _event("m-1", "ST-MISS-SOH", 1764841700, bays=12.0, soh=None),
            _event("m-2", "ST-MISS-SOH", 1764842100, bays=12.0, soh=None),
        ]
        feat = self.window_svc.assemble_single_station(
            "ST-MISS-SOH", ZONE, events, request_ts=REQUEST_TS, window_sec=WINDOW_SEC
        )
        self.assertIn("pack_soh_ratio", feat.missing_fields)
        self.assertEqual(feat.field_observed_counts["pack_soh_ratio"], 0)
        self.assertNotIn("pack_soh_ratio", feat.canonical_features)
        # Observed fields keep their available-case mean; nothing is zero-overwritten.
        self.assertAlmostEqual(feat.canonical_features["full_charged_bays"], 12.0, places=6)
        self.assertAlmostEqual(feat.canonical_features["queue_length"], 2.0, places=6)

    def test_pipeline_recovers_missing_soh_from_baseline_with_provenance(self) -> None:
        payload = {
            "batch_id": "miss-soh-batch",
            "request_ts": REQUEST_TS,
            "window_sec": WINDOW_SEC,
            "stations": [{"station_id": "ST-MISS-SOH", "zone_id": ZONE, "last_heartbeat_ts": REQUEST_TS - 50}],
            "events": [
                _event("m-1", "ST-MISS-SOH", 1764841700, soh=None),
                _event("m-2", "ST-MISS-SOH", 1764842100, soh=None),
            ],
        }
        pipeline = SwapFeaturePipeline(db_path=self.tmp_dir / "miss_soh.sqlite3")
        result = pipeline.build_feature_batch(payload, use_cache=False, export=False)
        self.assertTrue(result["reconciliation"]["reconciled_ok"])
        rec = result["recommendations"][0]
        self.assertEqual(rec["station_id"], "ST-MISS-SOH")
        self.assertEqual(rec["missing_fields"], ["pack_soh_ratio"])
        self.assertEqual(rec["field_observed_counts"]["pack_soh_ratio"], 0)
        # Recovered from the same zone + 18:00 weekday baseline (0.93), never 0.
        self.assertAlmostEqual(rec["effective_metrics"]["pack_soh_ratio"], 0.93, places=6)
        self.assertNotEqual(rec["effective_metrics"]["pack_soh_ratio"], 0.0)
        self.assertIn("zone_slot", rec["field_provenance"]["pack_soh_ratio"])
        # A missing SOH must not be misjudged as a physical-bound violation.
        self.assertNotIn("ST-MISS-SOH", result["ood_alerts"])
        self.assertEqual(rec["serving_tier"], "L0_REALTIME")
        self.assertEqual(rec["confidence"], 1.0)

    def test_pipeline_recovers_missing_bays_so_bay_value_is_not_zero(self) -> None:
        payload = {
            "batch_id": "miss-bays-batch",
            "request_ts": REQUEST_TS,
            "window_sec": WINDOW_SEC,
            "stations": [{"station_id": "ST-MISS-BAYS", "zone_id": ZONE, "last_heartbeat_ts": REQUEST_TS - 50}],
            "events": [
                _event("b-1", "ST-MISS-BAYS", 1764841700, bays=None),
                _event("b-2", "ST-MISS-BAYS", 1764842100, bays=None),
            ],
        }
        pipeline = SwapFeaturePipeline(db_path=self.tmp_dir / "miss_bays.sqlite3")
        result = pipeline.build_feature_batch(payload, use_cache=False, export=False)
        rec = result["recommendations"][0]
        self.assertEqual(rec["missing_fields"], ["full_charged_bays"])
        self.assertAlmostEqual(rec["effective_metrics"]["full_charged_bays"], 7.5, places=6)
        self.assertGreater(rec["effective_metrics"]["full_charged_bays"], 0.0)
        self.assertIn("missing_recovered", rec["field_provenance"]["full_charged_bays"])
        self.assertNotIn("ST-MISS-BAYS", result["ood_alerts"])


class TestAnomalyAdjudicationAtEntry(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _run(self, payload: dict, *, kwargs: dict | None = None, db_name: str = "adj.sqlite3") -> dict:
        pipeline = SwapFeaturePipeline(db_path=self.tmp_dir / db_name)
        return pipeline.build_feature_batch(payload, use_cache=False, export=False, **(kwargs or {}))

    def test_default_entry_adjudicates_whole_station_fallback(self) -> None:
        result = self._run(_single_anomaly_payload(), db_name="fb.sqlite3")
        self.assertEqual(result["ranking"]["anomaly_mode"], ANOMALY_MODE_STATION_FALLBACK)
        order = [r["station_id"] for r in result["recommendations"]]
        self.assertEqual(order[0], "ST-CLEAN-A")
        glitch = next(r for r in result["recommendations"] if r["station_id"] == "ST-GLITCH-ONE")
        self.assertEqual(glitch["anomaly_handling"], ANOMALY_MODE_STATION_FALLBACK)
        self.assertEqual(glitch["serving_tier"], "L2_ZONE_TIMESLOT")
        self.assertTrue(glitch["anomalous"])
        self.assertLess(glitch["confidence"], 1.0)
        self.assertEqual(glitch["anomaly"]["anomalous_reading_count"], 1)
        self.assertEqual(glitch["anomaly"]["anomaly_fields"], ["queue_length"])
        self.assertEqual(glitch["anomaly"]["reading_anomalies"][0]["reason"], "physical_bound_violation")
        # The anomaly station must not occupy the top with full confidence.
        top = result["recommendations"][0]
        self.assertFalse(top["anomalous"])
        self.assertEqual(top["confidence"], 1.0)

    def test_partial_confidence_keeps_healthy_metrics_and_lowers_confidence(self) -> None:
        result = self._run(
            _single_anomaly_payload(),
            kwargs={"anomaly_mode": ANOMALY_MODE_PARTIAL_CONFIDENCE},
            db_name="pc.sqlite3",
        )
        self.assertEqual(result["ranking"]["anomaly_mode"], ANOMALY_MODE_PARTIAL_CONFIDENCE)
        order = [r["station_id"] for r in result["recommendations"]]
        self.assertEqual(order[0], "ST-CLEAN-A")
        glitch = next(r for r in result["recommendations"] if r["station_id"] == "ST-GLITCH-ONE")
        self.assertEqual(glitch["serving_tier"], "L0_PARTIAL_CONFIDENCE")
        self.assertEqual(glitch["anomaly_handling"], ANOMALY_MODE_PARTIAL_CONFIDENCE)
        self.assertEqual(glitch["confidence"], 0.75)  # 0.8 cap - 0.05 * 1 anomaly field
        self.assertLess(glitch["confidence"], 1.0)
        # The 240 glitch reading is quarantined: healthy queue mean is (1+2)/2 = 1.5,
        # never the contaminated mean 81 and never the raw 240.
        self.assertAlmostEqual(glitch["effective_metrics"]["queue_length"], 1.5, places=6)
        self.assertAlmostEqual(glitch["effective_metrics"]["full_charged_bays"], 14.333333, places=5)
        self.assertEqual(glitch["field_provenance"]["queue_length"], "live_healthy_reading_mean")
        self.assertTrue(glitch["anomaly"]["quarantined"])
        self.assertTrue(glitch["rank_guard"]["below_full_confidence"])
        self.assertEqual(glitch["rank"], 2)

    def test_payload_level_alias_and_policy_object_select_partial_mode(self) -> None:
        # Payload top-level shorthand with alias spelling.
        result = self._run(_single_anomaly_payload("partial"), db_name="alias.sqlite3")
        self.assertEqual(result["ranking"]["anomaly_mode"], ANOMALY_MODE_PARTIAL_CONFIDENCE)
        glitch = next(r for r in result["recommendations"] if r["station_id"] == "ST-GLITCH-ONE")
        self.assertEqual(glitch["serving_tier"], "L0_PARTIAL_CONFIDENCE")

        # Payload ranking section with explicit confidence override.
        payload = _single_anomaly_payload()
        payload["guidance_ranking"] = {"anomaly_mode": "partial_confidence", "partial_confidence": 0.7}
        result2 = self._run(payload, db_name="section.sqlite3")
        glitch2 = next(r for r in result2["recommendations"] if r["station_id"] == "ST-GLITCH-ONE")
        # 0.7 cap - 0.05 per anomaly field, above the 0.6 floor.
        self.assertEqual(glitch2["confidence"], 0.65)

        # Explicit pipeline kwarg beats payload mode.
        payload3 = _single_anomaly_payload("partial_confidence")
        result3 = self._run(
            payload3,
            kwargs={"anomaly_mode": ANOMALY_MODE_STATION_FALLBACK},
            db_name="precedence.sqlite3",
        )
        glitch3 = next(r for r in result3["recommendations"] if r["station_id"] == "ST-GLITCH-ONE")
        self.assertEqual(glitch3["anomaly_handling"], ANOMALY_MODE_STATION_FALLBACK)

    def test_multiple_anomalous_readings_escalate_to_whole_station_fallback(self) -> None:
        payload = _single_anomaly_payload()
        payload["batch_id"] = "multi-anomaly"
        payload["events"].append(_event("glitch-bad-2", "ST-GLITCH-ONE", 1764842100, queue=240.0))
        # Now there are two distinct bad readings (glitch-bad @1900 and bad-2 @2100).
        result = self._run(
            payload,
            kwargs={"anomaly_mode": ANOMALY_MODE_PARTIAL_CONFIDENCE},
            db_name="multi.sqlite3",
        )
        glitch = next(r for r in result["recommendations"] if r["station_id"] == "ST-GLITCH-ONE")
        self.assertEqual(glitch["anomaly_handling"], ANOMALY_MODE_STATION_FALLBACK)
        self.assertEqual(glitch["serving_tier"], "L2_ZONE_TIMESLOT")
        self.assertEqual(glitch["anomaly"]["anomalous_reading_count"], 2)

    def test_unknown_mode_raises_at_entry(self) -> None:
        pipeline = SwapFeaturePipeline(db_path=self.tmp_dir / "bad.sqlite3")
        with self.assertRaises(ValueError):
            pipeline.build_feature_batch(
                _single_anomaly_payload(), use_cache=False, anomaly_mode="not-a-mode"
            )

    def test_cli_build_features_adjudicates_mode_and_validates(self) -> None:
        sample_copy = self.tmp_dir / "guidance.json"
        sample_copy.write_text(GUIDANCE_SAMPLE.read_text(encoding="utf-8"), encoding="utf-8")
        db = str(self.tmp_dir / "cli_adj.sqlite3")
        code, output = run_cli(
            [
                "--db-path", db,
                "build-features",
                "--input", str(sample_copy),
                "--no-cache",
                "--anomaly-mode",
                "partial-confidence",
            ]
        )
        self.assertEqual(code, 0, output)
        self.assertEqual(output["ranking"]["anomaly_mode"], ANOMALY_MODE_PARTIAL_CONFIDENCE)
        glitch = next(r for r in output["recommendations"] if r["station_id"] == "ST-GUIDE-GLITCH1")
        self.assertEqual(glitch["anomaly_handling"], ANOMALY_MODE_PARTIAL_CONFIDENCE)
        self.assertLess(glitch["confidence"], 1.0)

        code_bad, bad_output = run_cli(
            [
                "--db-path", db,
                "build-features",
                "--input", str(sample_copy),
                "--anomaly-mode",
                "bogus-mode",
            ]
        )
        self.assertEqual(code_bad, 2)
        self.assertEqual(bad_output["error"], "invalid_cli_arguments")

    def test_cli_guidance_demo_runs_both_modes_and_verifies_export(self) -> None:
        code, output = run_cli(["guidance-demo", "--anomaly-mode", "partial"])
        self.assertEqual(code, 0, output)
        self.assertTrue(output["reconciliation"]["reconciled_ok"])
        self.assertTrue(output["lineage"]["export_verified"])
        self.assertEqual(output["ranking"]["anomaly_mode"], ANOMALY_MODE_PARTIAL_CONFIDENCE)


class TestTrendAndPressureOrderVisibility(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_guidance_sample_trend_overturns_legacy_mean_order(self) -> None:
        payload = json.loads(GUIDANCE_SAMPLE.read_text(encoding="utf-8"))
        pipeline = SwapFeaturePipeline(db_path=self.tmp_dir / "trend.sqlite3")
        result = pipeline.build_feature_batch(payload, use_cache=False, export=False)
        recs = {r["station_id"]: r for r in result["recommendations"]}
        order = [r["station_id"] for r in result["recommendations"]]
        # ST-GUIDE-STABLE has a flat queue (trend 0); ST-GUIDE-TRENDUP rises 1 -> 9
        # (trend +8). Their legacy mean-only scores rank TRENDUP slightly higher,
        # but the trend/pressure-adjusted guidance order puts STABLE first.
        self.assertLess(order.index("ST-GUIDE-STABLE"), order.index("ST-GUIDE-TRENDUP"))
        stable = recs["ST-GUIDE-STABLE"]
        trendup = recs["ST-GUIDE-TRENDUP"]
        self.assertEqual(stable["queue_length_trend"], 0.0)
        self.assertEqual(trendup["queue_length_trend"], 8.0)
        self.assertIn("queue_trend", trendup)
        self.assertAlmostEqual(trendup["bay_pressure_index"], 0.424242, places=5)
        self.assertIn("bay_pressure", stable)
        self.assertLess(trendup["ranking_factors"]["queue_trend_logit"], 0.0)
        self.assertLess(trendup["ranking_factors"]["bay_pressure_logit"], 0.0)
        self.assertGreater(stable["guidance_score"], trendup["guidance_score"])
        # Ranks are dense 1..N and the batch report order matches the payload order.
        self.assertEqual([r["rank"] for r in result["recommendations"]], list(range(1, len(order) + 1)))
        self.assertEqual(result["ranking"]["order"], order)
        # The emitted recommendation_score is the authoritative ordering score and
        # stays non-increasing along the returned order; M5 serving score is preserved.
        emitted_scores = [r["recommendation_score"] for r in result["recommendations"]]
        self.assertEqual(emitted_scores, sorted(emitted_scores, reverse=True))
        self.assertTrue(
            all(r["recommendation_score"] == r["guidance_score"] for r in result["recommendations"])
        )
        self.assertIn("base_recommendation_score", result["recommendations"][0])
        # Every recommendation carries the visible evidence block.
        for rec in result["recommendations"]:
            self.assertIn("ranking_factors", rec)
            self.assertIn("queue_length_trend", rec)
            self.assertIn("bay_pressure_index", rec)

    def test_rank_prefers_flat_queue_over_rising_queue_with_identical_metrics(self) -> None:
        cfg = GuidanceRankingConfig()
        metrics = {
            "full_charged_bays": 10.0,
            "queue_length": 4.0,
            "queue_wait_sec": 260.0,
            "swap_cycle_sec": 220.0,
            "pack_soh_ratio": 0.94,
            "grid_load_kw": 420.0,
        }

        def resolved(sid: str) -> ResolvedStationFeature:
            return ResolvedStationFeature(
                station_id=sid,
                zone_id=ZONE,
                window_start=1764841500,
                window_end=REQUEST_TS,
                schema_generation=1,
                param_digest="digest0000000001",
                serving_tier="L0_REALTIME",
                used_fallback=False,
                fallback_reasons=(),
                confidence=1.0,
                effective_metrics=dict(metrics),
                normalized_features={},
                recommendation_score=0.5,
                baseline_source_tag=f"live:{sid}",
            )

        def window(sid: str, trend: float) -> StationWindowFeatures:
            return StationWindowFeatures(
                station_id=sid,
                zone_id=ZONE,
                window_start=1764841500,
                window_end=REQUEST_TS,
                schema_generation=1,
                param_digest="digest0000000001",
                event_count=3,
                dedup_dropped_count=0,
                leaked_blocked_count=0,
                bucket_empty=False,
                latest_event_ts=1764842200,
                canonical_features=dict(metrics),
                auxiliary_stats={"queue_length_trend": trend, "bay_pressure_index": 0.4},
            )

        batch = GuidanceRanker().rank(
            resolved_map={"ST-FLAT": resolved("ST-FLAT"), "ST-UP": resolved("ST-UP")},
            window_map={"ST-FLAT": window("ST-FLAT", 0.0), "ST-UP": window("ST-UP", 8.0)},
            encoded_map={},
            quality_map={},
            config=cfg,
        )
        self.assertEqual(batch.order_ids(), ["ST-FLAT", "ST-UP"])
        flat, up = batch.views
        self.assertGreater(flat.guidance_score, up.guidance_score)
        self.assertLess(up.ranking_factors["queue_trend_logit"], 0.0)

    def test_score_terms_are_bounded_and_pressure_penalizes_scarcity(self) -> None:
        cfg = GuidanceRankingConfig()
        healthy, f_ok = compute_guidance_score(
            {"full_charged_bays": 14.0, "queue_length": 0.0, "queue_wait_sec": 80.0,
             "swap_cycle_sec": 200.0, "pack_soh_ratio": 0.97, "grid_load_kw": 300.0},
            queue_trend=0.0, confidence=1.0, config=cfg,
        )
        congested, f_bad = compute_guidance_score(
            {"full_charged_bays": 3.0, "queue_length": 6.0, "queue_wait_sec": 520.0,
             "swap_cycle_sec": 260.0, "pack_soh_ratio": 0.90, "grid_load_kw": 700.0},
            queue_trend=6.0, confidence=1.0, config=cfg,
        )
        self.assertTrue(0.0 <= healthy <= 1.0 and 0.0 <= congested <= 1.0)
        self.assertGreater(healthy, congested)
        self.assertEqual(f_ok["bay_pressure_index"], 0.0)  # zero queue -> zero pressure
        self.assertAlmostEqual(f_bad["bay_pressure_index"], 2.0, places=6)  # 6 queue / 3 bays
        self.assertLess(f_bad["bay_pressure_logit"], 0.0)


class TestAnomalyRankGuard(unittest.TestCase):
    def test_ranker_backstop_demotes_anomaly_claiming_full_confidence(self) -> None:
        cfg = GuidanceRankingConfig()
        resolved = ResolvedStationFeature(
            station_id="ST-GUARD",
            zone_id=ZONE,
            window_start=1764841500,
            window_end=REQUEST_TS,
            schema_generation=1,
            param_digest="digest0000000001",
            serving_tier="L0_REALTIME",
            used_fallback=False,
            fallback_reasons=(),
            confidence=1.0,  # anomalous but wrongly at full confidence
            effective_metrics={
                "full_charged_bays": 16.0, "queue_length": 0.0, "queue_wait_sec": 70.0,
                "swap_cycle_sec": 195.0, "pack_soh_ratio": 0.97, "grid_load_kw": 300.0,
            },
            normalized_features={},
            recommendation_score=0.99,
            baseline_source_tag="live:ST-GUARD",
        )
        quality = ReadingQualityReport(
            station_id="ST-GUARD",
            scanned_reading_count=3,
            anomalies=(
                FieldAnomaly("e-bad", 1764841900, "queue_length", "240.0",
                             "physical_bound_violation", "[0.0, 120.0]"),
            ),
            anomalous_reading_ids=("e-bad",),
            healthy_reading_count=2,
            healthy_field_means={"queue_length": 1.5},
        )
        batch = GuidanceRanker().rank(
            resolved_map={"ST-GUARD": resolved},
            window_map={},
            encoded_map={},
            quality_map={"ST-GUARD": quality},
            config=cfg,
        )
        view = batch.views[0]
        self.assertEqual(view.anomaly_handling, ANOMALY_MODE_STATION_FALLBACK)
        self.assertTrue(view.rank_guard["guard_demoted"])
        self.assertIn("ST-GUARD", batch.guard_actions)
        self.assertLess(view.guidance_score, 0.99)


class TestRankingConfigAndEntryResolution(unittest.TestCase):
    def test_mode_alias_normalization(self) -> None:
        self.assertEqual(normalize_anomaly_mode("partial"), ANOMALY_MODE_PARTIAL_CONFIDENCE)
        self.assertEqual(normalize_anomaly_mode("PARTIAL-CONFIDENCE"), ANOMALY_MODE_PARTIAL_CONFIDENCE)
        self.assertEqual(normalize_anomaly_mode("fallback"), ANOMALY_MODE_STATION_FALLBACK)
        self.assertEqual(normalize_anomaly_mode(None), ANOMALY_MODE_STATION_FALLBACK)
        with self.assertRaises(ValueError):
            normalize_anomaly_mode("nope")

    def test_policy_section_and_precedence(self) -> None:
        service = GuidanceRankingService({"guidance_ranking": {"anomaly_mode": "partial", "partial_confidence": 0.7}})
        self.assertEqual(service.default_config.anomaly_mode, ANOMALY_MODE_PARTIAL_CONFIDENCE)
        self.assertEqual(service.default_config.partial_confidence, 0.7)

        resolved = service.resolve_config(
            payload={"anomaly_mode": "fallback"},
            anomaly_mode="partial_confidence",
        )
        self.assertEqual(resolved.anomaly_mode, ANOMALY_MODE_PARTIAL_CONFIDENCE)

        from_payload = service.resolve_config(payload={"guidance_ranking": {"anomaly_mode": "partial_confidence"}})
        self.assertEqual(from_payload.anomaly_mode, ANOMALY_MODE_PARTIAL_CONFIDENCE)

    def test_config_digest_is_stable_and_mode_sensitive(self) -> None:
        cfg_a = GuidanceRankingConfig(anomaly_mode=ANOMALY_MODE_STATION_FALLBACK)
        cfg_b = GuidanceRankingConfig(anomaly_mode=ANOMALY_MODE_STATION_FALLBACK)
        cfg_c = GuidanceRankingConfig(anomaly_mode=ANOMALY_MODE_PARTIAL_CONFIDENCE)
        self.assertEqual(cfg_a.digest(), cfg_b.digest())
        self.assertNotEqual(cfg_a.digest(), cfg_c.digest())

    def test_partial_confidence_decay_has_floor(self) -> None:
        cfg = GuidanceRankingConfig(partial_confidence=0.8, partial_confidence_floor=0.6,
                                    confidence_penalty_per_anomaly_field=0.05)
        self.assertEqual(cfg.partial_confidence_for(1), 0.75)
        self.assertEqual(cfg.partial_confidence_for(10), 0.6)


class TestGuidanceSampleInvariance(unittest.TestCase):
    def test_reversed_event_order_yields_identical_partial_ranking(self) -> None:
        payload = json.loads(GUIDANCE_SAMPLE.read_text(encoding="utf-8"))
        payload["anomaly_mode"] = ANOMALY_MODE_PARTIAL_CONFIDENCE
        reversed_payload = copy.deepcopy(payload)
        reversed_payload["events"] = list(reversed(payload["events"]))

        with tempfile.TemporaryDirectory() as td:
            p1 = SwapFeaturePipeline(db_path=Path(td) / "inv1.sqlite3")
            p2 = SwapFeaturePipeline(db_path=Path(td) / "inv2.sqlite3")
            r1 = p1.build_feature_batch(payload, use_cache=False, export=False)
            r2 = p2.build_feature_batch(reversed_payload, use_cache=False, export=False)
        self.assertEqual(r1["recommendations"], r2["recommendations"])
        self.assertEqual(r1["ranking"]["order"], r2["ranking"]["order"])


class TestReadingQualityScannerDirect(unittest.TestCase):
    def test_scanner_quarantines_out_of_range_and_non_finite(self) -> None:
        from charging_rec_feats.station_schema_evolver.contracts import BridgedSwapRecord

        records = [
            BridgedSwapRecord(
                event_id="e1", station_id="ST-Q", zone_id=ZONE, event_ts=1000,
                label_available_ts=1010, source_schema="v2", schema_generation=1,
                param_digest="d", metrics={"queue_length": 2.0, "full_charged_bays": 10.0},
            ),
            BridgedSwapRecord(
                event_id="e2", station_id="ST-Q", zone_id=ZONE, event_ts=1100,
                label_available_ts=1110, source_schema="v2", schema_generation=1,
                param_digest="d", metrics={"queue_length": 250.0, "full_charged_bays": -1.0},
            ),
        ]
        report = ReadingQualityScanner().scan("ST-Q", records)
        self.assertTrue(report.detected)
        self.assertEqual(report.anomalous_reading_ids, ("e2",))
        self.assertEqual(set(report.anomaly_fields), {"queue_length", "full_charged_bays"})
        # Healthy-only means exclude the glitch values.
        self.assertAlmostEqual(report.healthy_field_means["queue_length"], 2.0)
        self.assertAlmostEqual(report.healthy_field_means["full_charged_bays"], 10.0)
        self.assertEqual(report.healthy_reading_count, 1)


if __name__ == "__main__":
    unittest.main()
