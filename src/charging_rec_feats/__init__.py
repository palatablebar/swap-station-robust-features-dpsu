"""Online swap station recommendation feature evolution, time fence, and zone fallback."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Sequence

from charging_rec_feats.battery_norm_encoder import BatteryNormEncoderService
from charging_rec_feats.core.swap_wal_db import SwapWalStore, load_policy_config
from charging_rec_feats.edge_cache_validator import (
    CacheLookupDecision,
    EdgeCacheValidatorService,
)
from charging_rec_feats.leakage_time_fence import LeakageTimeFenceService
from charging_rec_feats.station_schema_evolver import (
    FieldBridgeRule,
    SchemaGenerationSnapshot,
    StationSchemaEvolverService,
)
from charging_rec_feats.swap_event_window import SwapEventWindowService
from charging_rec_feats.swap_feature_journal import SwapFeatureJournalService
from charging_rec_feats.zone_baseline_backup import (
    ResolvedStationFeature,
    StationHealthContext,
    ZoneBaselineBackupService,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_BASELINES_PATH = PROJECT_ROOT / "sample_data" / "zone_hourly_baselines.json"


class SwapFeaturePipeline:
    """End-to-end coordinator wiring all seven swap feature subsystems over SQLite WAL."""

    def __init__(
        self,
        db_path: str | Path,
        policy_path: str | Path | None = None,
        baselines_path: str | Path | None = None,
        export_dir: str | Path | None = None,
    ) -> None:
        self.policy = load_policy_config(policy_path)
        self.store = SwapWalStore(db_path)
        self.export_dir = Path(export_dir) if export_dir else None

        self.schema_service = StationSchemaEvolverService(self.store, policy=self.policy)
        self.fence_service = LeakageTimeFenceService(policy=self.policy)
        self.window_service = SwapEventWindowService(
            schema_service=self.schema_service,
            fence_service=self.fence_service,
            policy=self.policy,
        )
        self.norm_service = BatteryNormEncoderService(policy=self.policy)
        self.fallback_service = ZoneBaselineBackupService(policy=self.policy)
        self.cache_service = EdgeCacheValidatorService(self.store, policy=self.policy)
        self.journal_service = SwapFeatureJournalService(self.store)

        chosen_baselines = Path(baselines_path) if baselines_path else DEFAULT_BASELINES_PATH
        if chosen_baselines.is_file():
            self.fallback_service.load_profiles_from_file(chosen_baselines)

    def current_schema(self) -> SchemaGenerationSnapshot:
        return self.schema_service.current_snapshot()

    def evolve_schema(
        self,
        expected_generation: int,
        schema_version: str,
        operator_params: dict[str, Any],
        extra_bridge_rules: Sequence[FieldBridgeRule] = (),
        change_note: str = "",
        updated_by: str = "operator",
        now_ts: int | None = None,
    ) -> dict[str, Any]:
        """Advance WAL schema generation with CAS lock and sweep stale edge cache entries."""
        snapshot = self.schema_service.evolve_generation(
            expected_generation=expected_generation,
            schema_version=schema_version,
            operator_params=operator_params,
            extra_bridge_rules=extra_bridge_rules,
            change_note=change_note,
            updated_by=updated_by,
            updated_at=now_ts,
        )
        sweep_ts = int(now_ts) if now_ts is not None else snapshot.updated_at
        sweep = self.cache_service.invalidate_for_snapshot(snapshot, now_ts=sweep_ts)
        return {
            "snapshot": snapshot.to_dict(),
            "cache_sweep": sweep.to_dict(),
        }

    def build_feature_batch(
        self,
        payload: dict[str, Any],
        use_cache: bool = True,
        export: bool = False,
    ) -> dict[str, Any]:
        """Run full point-in-time fenced feature assembly, encoding, fallback, cache, and journal."""
        snapshot = self.schema_service.current_snapshot()
        batch_id = str(payload.get("batch_id") or "swap_run_default")
        request_ts = int(payload["request_ts"])
        window_sec = payload.get("window_sec")
        window_spec = self.window_service.build_window_spec(
            request_ts=request_ts,
            window_sec=int(window_sec) if window_sec is not None else None,
            snapshot=snapshot,
        )

        ref_rows = payload.get("reference_history") or []
        if ref_rows:
            self.norm_service.fit_reference(ref_rows)

        stations_raw = payload.get("stations") or []
        station_zones: dict[str, str] = {}
        health_map: dict[str, StationHealthContext] = {}
        for item in stations_raw:
            sid = str(item["station_id"])
            zid = str(item.get("zone_id") or "unknown-zone")
            station_zones[sid] = zid
            health_map[sid] = StationHealthContext(
                station_id=sid,
                zone_id=zid,
                is_new_station=bool(item.get("is_new_station", False)),
                is_offline=bool(item.get("is_offline", False)),
                last_heartbeat_ts=(
                    None if item.get("last_heartbeat_ts") is None else int(item["last_heartbeat_ts"])
                ),
                recent_healthy_metrics=item.get("recent_healthy_metrics"),
            )

        raw_events = payload.get("events") or []
        bridged = self.schema_service.bridge_batch(raw_events, snapshot=snapshot)
        for rec in bridged:
            station_zones.setdefault(rec.station_id, rec.zone_id)

        fence_report = self.fence_service.fence_batch(
            station_zones=station_zones,
            events=bridged,
            window_start=window_spec.start_ts,
            decision_ts=window_spec.end_ts,
            snapshot=snapshot,
        )
        window_batch = self.window_service.assemble_batch(
            station_zones=station_zones,
            raw_events=raw_events,
            request_ts=request_ts,
            window_sec=window_spec.duration_sec,
            snapshot=snapshot,
        )

        ood_limit = float(snapshot.operator_params.get("ood_z_threshold", self.norm_service.config.ood_z_threshold))
        encoded_map = self.norm_service.encode_batch(
            window_batch.station_features,
            ood_z_threshold=ood_limit,
        )

        cache_decisions: dict[str, CacheLookupDecision] = {}
        resolved_map: dict[str, ResolvedStationFeature] = {}
        ood_rejected_ids: set[str] = set()

        for sid in sorted(station_zones):
            enc = encoded_map[sid]
            if enc.ood_rejected:
                ood_rejected_ids.add(sid)

            decision = self.cache_service.check_cache(
                station_id=sid,
                window_start=window_spec.start_ts,
                window_end=window_spec.end_ts,
                snapshot=snapshot,
                now_ts=request_ts,
            )
            cache_decisions[sid] = decision

            if use_cache and decision.is_hit and decision.cached_payload is not None:
                cached = decision.cached_payload
                resolved_map[sid] = ResolvedStationFeature(
                    station_id=str(cached["station_id"]),
                    zone_id=str(cached["zone_id"]),
                    window_start=int(cached["window_start"]),
                    window_end=int(cached["window_end"]),
                    schema_generation=int(cached["schema_generation"]),
                    param_digest=str(cached["param_digest"]),
                    serving_tier=str(cached["serving_tier"]),
                    used_fallback=bool(cached["used_fallback"]),
                    fallback_reasons=tuple(cached.get("fallback_reasons") or ()),
                    confidence=float(cached["confidence"]),
                    effective_metrics={k: float(v) for k, v in cached["effective_metrics"].items()},
                    normalized_features={k: float(v) for k, v in cached["normalized_features"].items()},
                    recommendation_score=float(cached["recommendation_score"]),
                    baseline_source_tag=str(cached["baseline_source_tag"]),
                )
            else:
                resolved = self.fallback_service.resolve_station(
                    window_features=window_batch.station_features[sid],
                    encoded_features=enc,
                    snapshot=snapshot,
                    request_ts=request_ts,
                    health=health_map.get(sid),
                )
                resolved_map[sid] = resolved
                if use_cache:
                    self.cache_service.store_entry(
                        station_id=sid,
                        window_start=window_spec.start_ts,
                        window_end=window_spec.end_ts,
                        snapshot=snapshot,
                        payload=resolved.to_dict(),
                        now_ts=request_ts,
                    )

        target_export_dir = self.export_dir if export else None
        lineage_rec, recon_report = self.journal_service.record_reconciled_batch(
            batch_id=batch_id,
            request_ts=request_ts,
            window_start=window_spec.start_ts,
            window_end=window_spec.end_ts,
            snapshot=snapshot,
            fence_report=fence_report,
            resolved_map=resolved_map,
            cache_decisions=cache_decisions,
            ood_rejected_station_ids=ood_rejected_ids,
            export_dir=target_export_dir,
            recorded_at=request_ts,
        )

        ranked = sorted(
            resolved_map.values(),
            key=lambda item: (-item.recommendation_score, item.station_id),
        )
        return {
            "batch_id": batch_id,
            "schema": snapshot.to_dict(),
            "window": window_spec.to_dict(),
            "reconciliation": recon_report.to_dict(),
            "lineage": lineage_rec.to_dict(),
            "cache_decisions": {sid: dec.to_dict() for sid, dec in sorted(cache_decisions.items())},
            "ood_alerts": {
                sid: [a.to_dict() for a in encoded_map[sid].ood_alerts]
                for sid in sorted(encoded_map)
                if encoded_map[sid].ood_alerts
            },
            "recommendations": [item.to_dict() for item in ranked],
        }


__all__ = ["SwapFeaturePipeline"]
