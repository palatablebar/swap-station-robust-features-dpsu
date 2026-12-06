"""WAL lineage ledger, zero-leakage reconciliation engine, and atomic JSON export."""

from __future__ import annotations

import json
import math
import time
from pathlib import Path
from typing import Any, Mapping, Sequence

from charging_rec_feats.core.swap_wal_db import (
    SwapWalStore,
    atomic_write_json,
    canonical_json_digest,
)
from charging_rec_feats.edge_cache_validator.contracts import CacheLookupDecision
from charging_rec_feats.leakage_time_fence.contracts import FenceBatchReport
from charging_rec_feats.station_schema_evolver.contracts import SchemaGenerationSnapshot
from charging_rec_feats.swap_feature_journal.contracts import (
    BatchLineageRecord,
    ReconciliationCheck,
    ReconciliationReport,
)
from charging_rec_feats.zone_baseline_backup.contracts import ResolvedStationFeature


class LineageLedger:
    """Reconciles feature batches, persists WAL audit rows, and performs atomic JSON exports."""

    def __init__(self, store: SwapWalStore) -> None:
        self._store = store

    def reconcile(
        self,
        batch_id: str,
        snapshot: SchemaGenerationSnapshot,
        fence_report: FenceBatchReport,
        resolved_map: Mapping[str, ResolvedStationFeature],
        cache_decisions: Mapping[str, CacheLookupDecision],
        ood_rejected_station_ids: set[str],
    ) -> ReconciliationReport:
        """Run zero-leakage, generation alignment, finite-metric, and cache consistency checks."""
        checks: list[ReconciliationCheck] = []

        # Check 1: Zero future event crossings inside admitted slices.
        allow_equal = bool(snapshot.operator_params.get("allow_boundary_equal", False))
        leaked_inside_admitted: list[str] = []
        for sid, slc in sorted(fence_report.slices_by_station.items()):
            for rec in slc.admitted_events:
                crossed = (
                    rec.event_ts > slc.decision_ts
                    if allow_equal
                    else rec.event_ts >= slc.decision_ts
                )
                if crossed or rec.label_available_ts > slc.decision_ts:
                    leaked_inside_admitted.append(f"{sid}:{rec.event_id}")
        checks.append(
            ReconciliationCheck(
                check_name="zero_future_leakage",
                passed=len(leaked_inside_admitted) == 0,
                detail=(
                    f"0 admitted future crossings ({fence_report.total_leaked_blocked} blocked by fence)"
                    if not leaked_inside_admitted
                    else f"future leakage detected: {', '.join(leaked_inside_admitted[:5])}"
                ),
            )
        )

        # Check 2: Schema generation & param_digest propagation across all resolved stations.
        mismatched_gen: list[str] = []
        for sid, feat in sorted(resolved_map.items()):
            if (
                feat.schema_generation != snapshot.generation
                or feat.param_digest != snapshot.param_digest
            ):
                mismatched_gen.append(f"{sid}(g{feat.schema_generation}/{feat.param_digest})")
        checks.append(
            ReconciliationCheck(
                check_name="generation_digest_alignment",
                passed=len(mismatched_gen) == 0,
                detail=(
                    f"all {len(resolved_map)} stations aligned to g{snapshot.generation}/{snapshot.param_digest}"
                    if not mismatched_gen
                    else f"generation drift on: {', '.join(mismatched_gen[:5])}"
                ),
            )
        )

        # Check 3: Cache hits strictly match active generation and param_digest.
        stale_cache_hits: list[str] = []
        cache_hits = 0
        cache_misses = 0
        for sid, dec in sorted(cache_decisions.items()):
            if dec.is_hit:
                cache_hits += 1
                if (
                    dec.matched_generation != snapshot.generation
                    or dec.active_param_digest != snapshot.param_digest
                ):
                    stale_cache_hits.append(sid)
            else:
                cache_misses += 1
        checks.append(
            ReconciliationCheck(
                check_name="cache_generation_integrity",
                passed=len(stale_cache_hits) == 0,
                detail=(
                    f"hits={cache_hits}, misses={cache_misses}, stale_hits=0"
                    if not stale_cache_hits
                    else f"stale cache served for: {', '.join(stale_cache_hits[:5])}"
                ),
            )
        )

        # Check 4: Every emitted effective metric and recommendation score is finite.
        non_finite_hits: list[str] = []
        for sid, feat in sorted(resolved_map.items()):
            if not math.isfinite(feat.recommendation_score):
                non_finite_hits.append(f"{sid}:score")
            for k, v in feat.effective_metrics.items():
                if not math.isfinite(v):
                    non_finite_hits.append(f"{sid}:{k}")
        checks.append(
            ReconciliationCheck(
                check_name="finite_output_guarantee",
                passed=len(non_finite_hits) == 0,
                detail=(
                    "all effective metrics and scores are finite"
                    if not non_finite_hits
                    else f"non-finite values: {', '.join(non_finite_hits[:5])}"
                ),
            )
        )

        tier_breakdown: dict[str, int] = {}
        fallback_count = 0
        for feat in resolved_map.values():
            tier_breakdown[feat.serving_tier] = tier_breakdown.get(feat.serving_tier, 0) + 1
            if feat.used_fallback:
                fallback_count += 1

        reconciled_ok = all(chk.passed for chk in checks)
        return ReconciliationReport(
            batch_id=batch_id,
            reconciled_ok=reconciled_ok,
            checks=tuple(checks),
            station_count=len(resolved_map),
            leaked_events_blocked=fence_report.total_leaked_blocked,
            empty_buckets_count=len(fence_report.empty_station_ids),
            ood_rejected_count=len(ood_rejected_station_ids),
            fallback_count=fallback_count,
            tier_breakdown=tier_breakdown,
            cache_hits=cache_hits,
            cache_misses=cache_misses,
        )

    def persist_and_export(
        self,
        batch_id: str,
        request_ts: int,
        window_start: int,
        window_end: int,
        snapshot: SchemaGenerationSnapshot,
        resolved_map: Mapping[str, ResolvedStationFeature],
        reconciliation: ReconciliationReport,
        export_dir: str | Path | None = None,
        recorded_at: int | None = None,
        ranked_views: Sequence[Any] | None = None,
    ) -> BatchLineageRecord:
        """Persist WAL lineage row and atomically export feature batch JSON if export_dir set."""
        ts = int(time.time()) if recorded_at is None else int(recorded_at)
        if ranked_views:
            ranked_payloads = [view.to_dict() for view in ranked_views]
            ranked_station_ids = [str(view.station_id) for view in ranked_views]
        else:
            ranked_stations = sorted(
                resolved_map.values(),
                key=lambda item: (-item.recommendation_score, item.station_id),
            )
            ranked_payloads = [item.to_dict() for item in ranked_stations]
            ranked_station_ids = [item.station_id for item in ranked_stations]
        export_payload: dict[str, Any] = {
            "batch_id": batch_id,
            "request_ts": request_ts,
            "window": {"start_ts": window_start, "end_ts": window_end},
            "schema": {
                "generation": snapshot.generation,
                "schema_version": snapshot.schema_version,
                "param_digest": snapshot.param_digest,
            },
            "reconciliation": reconciliation.to_dict(),
            "recommendations": ranked_payloads,
        }
        payload_digest = canonical_json_digest(export_payload, length=24)

        export_path_str = ""
        if export_dir is not None:
            dest_file = Path(export_dir) / f"swap_batch_{batch_id}_g{snapshot.generation}.json"
            written = atomic_write_json(
                dest_file,
                {**export_payload, "payload_digest": payload_digest},
            )
            export_path_str = str(written)

        summary_obj = {
            "reconciliation": reconciliation.to_dict(),
            "ranked_station_ids": ranked_station_ids,
        }
        summary_json = json.dumps(summary_obj, sort_keys=True, ensure_ascii=False)

        with self._store.transaction() as conn:
            conn.execute(
                """
                INSERT INTO feature_lineage_journal (
                    batch_id, request_ts, window_start, window_end,
                    schema_generation, param_digest, station_count,
                    leaked_events_blocked, empty_buckets_count, ood_rejected_count,
                    fallback_count, cache_hits, cache_misses, reconciled_ok,
                    payload_digest, export_path, recorded_at, summary_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(batch_id) DO UPDATE SET
                    schema_generation = excluded.schema_generation,
                    param_digest = excluded.param_digest,
                    station_count = excluded.station_count,
                    leaked_events_blocked = excluded.leaked_events_blocked,
                    empty_buckets_count = excluded.empty_buckets_count,
                    ood_rejected_count = excluded.ood_rejected_count,
                    fallback_count = excluded.fallback_count,
                    cache_hits = excluded.cache_hits,
                    cache_misses = excluded.cache_misses,
                    reconciled_ok = excluded.reconciled_ok,
                    payload_digest = excluded.payload_digest,
                    export_path = excluded.export_path,
                    recorded_at = excluded.recorded_at,
                    summary_json = excluded.summary_json;
                """,
                (
                    batch_id,
                    int(request_ts),
                    int(window_start),
                    int(window_end),
                    snapshot.generation,
                    snapshot.param_digest,
                    reconciliation.station_count,
                    reconciliation.leaked_events_blocked,
                    reconciliation.empty_buckets_count,
                    reconciliation.ood_rejected_count,
                    reconciliation.fallback_count,
                    reconciliation.cache_hits,
                    reconciliation.cache_misses,
                    1 if reconciliation.reconciled_ok else 0,
                    payload_digest,
                    export_path_str,
                    ts,
                    summary_json,
                ),
            )

        return BatchLineageRecord(
            batch_id=batch_id,
            request_ts=int(request_ts),
            window_start=int(window_start),
            window_end=int(window_end),
            schema_generation=snapshot.generation,
            param_digest=snapshot.param_digest,
            station_count=reconciliation.station_count,
            leaked_events_blocked=reconciliation.leaked_events_blocked,
            empty_buckets_count=reconciliation.empty_buckets_count,
            ood_rejected_count=reconciliation.ood_rejected_count,
            fallback_count=reconciliation.fallback_count,
            cache_hits=reconciliation.cache_hits,
            cache_misses=reconciliation.cache_misses,
            reconciled_ok=reconciliation.reconciled_ok,
            payload_digest=payload_digest,
            export_path=export_path_str,
            recorded_at=ts,
            summary=summary_obj,
        )

    def fetch_recent(self, limit: int = 20) -> list[BatchLineageRecord]:
        with self._store.read_connection() as conn:
            rows = conn.execute(
                """
                SELECT * FROM feature_lineage_journal
                ORDER BY recorded_at DESC, batch_id DESC
                LIMIT ?;
                """,
                (max(1, int(limit)),),
            ).fetchall()
            return [self._row_to_record(row) for row in rows]

    def verify_export_integrity(self, batch_id: str) -> tuple[bool, str]:
        """Re-read an exported JSON file and verify its canonical digest against WAL journal."""
        with self._store.read_connection() as conn:
            row = conn.execute(
                "SELECT payload_digest, export_path FROM feature_lineage_journal WHERE batch_id = ?;",
                (batch_id,),
            ).fetchone()
            if row is None:
                return False, f"batch_id not found in journal: {batch_id}"
            export_path = str(row["export_path"])
            if not export_path or not Path(export_path).is_file():
                return False, f"export file missing for batch {batch_id}: {export_path}"
            with open(export_path, "r", encoding="utf-8") as handle:
                raw = json.load(handle)
            raw_copy = {k: v for k, v in raw.items() if k != "payload_digest"}
            recomputed = canonical_json_digest(raw_copy, length=24)
            expected = str(row["payload_digest"])
            if recomputed != expected:
                return False, f"digest mismatch: expected {expected}, got {recomputed}"
            return True, f"verified export digest {expected}"

    @staticmethod
    def _row_to_record(row: Any) -> BatchLineageRecord:
        return BatchLineageRecord(
            batch_id=str(row["batch_id"]),
            request_ts=int(row["request_ts"]),
            window_start=int(row["window_start"]),
            window_end=int(row["window_end"]),
            schema_generation=int(row["schema_generation"]),
            param_digest=str(row["param_digest"]),
            station_count=int(row["station_count"]),
            leaked_events_blocked=int(row["leaked_events_blocked"]),
            empty_buckets_count=int(row["empty_buckets_count"]),
            ood_rejected_count=int(row["ood_rejected_count"]),
            fallback_count=int(row["fallback_count"]),
            cache_hits=int(row["cache_hits"]),
            cache_misses=int(row["cache_misses"]),
            reconciled_ok=bool(int(row["reconciled_ok"])),
            payload_digest=str(row["payload_digest"]),
            export_path=str(row["export_path"]),
            recorded_at=int(row["recorded_at"]),
            summary=json.loads(row["summary_json"]),
        )
