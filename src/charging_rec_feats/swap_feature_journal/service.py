"""Service facade for swap feature lineage auditing and atomic batch export."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Mapping, Sequence

from charging_rec_feats.core.swap_wal_db import SwapWalStore
from charging_rec_feats.edge_cache_validator.contracts import CacheLookupDecision
from charging_rec_feats.leakage_time_fence.contracts import FenceBatchReport
from charging_rec_feats.station_schema_evolver.contracts import SchemaGenerationSnapshot
from charging_rec_feats.swap_feature_journal.contracts import (
    BatchLineageRecord,
    ReconciliationReport,
)
from charging_rec_feats.swap_feature_journal.lineage_ledger import LineageLedger
from charging_rec_feats.zone_baseline_backup.contracts import ResolvedStationFeature


class SwapFeatureJournalService:
    """Reconciles, persists, exports, and verifies swap recommendation feature batches."""

    def __init__(self, store: SwapWalStore) -> None:
        self._ledger = LineageLedger(store)

    def record_reconciled_batch(
        self,
        batch_id: str,
        request_ts: int,
        window_start: int,
        window_end: int,
        snapshot: SchemaGenerationSnapshot,
        fence_report: FenceBatchReport,
        resolved_map: Mapping[str, ResolvedStationFeature],
        cache_decisions: Mapping[str, CacheLookupDecision],
        ood_rejected_station_ids: set[str],
        export_dir: str | Path | None = None,
        recorded_at: int | None = None,
        ranked_views: Sequence[Any] | None = None,
    ) -> tuple[BatchLineageRecord, ReconciliationReport]:
        """Reconcile a feature batch, persist WAL audit lineage, and atomically export JSON.

        When ``ranked_views`` (M8 ``RankedRecommendation`` views exposing ``to_dict``
        and ``station_id``) is supplied, the exported recommendations and WAL summary
        preserve the final guidance order; otherwise the legacy score-sorted order is
        used for backward compatibility.
        """
        reconciliation = self._ledger.reconcile(
            batch_id=batch_id,
            snapshot=snapshot,
            fence_report=fence_report,
            resolved_map=resolved_map,
            cache_decisions=cache_decisions,
            ood_rejected_station_ids=ood_rejected_station_ids,
        )
        record = self._ledger.persist_and_export(
            batch_id=batch_id,
            request_ts=request_ts,
            window_start=window_start,
            window_end=window_end,
            snapshot=snapshot,
            resolved_map=resolved_map,
            reconciliation=reconciliation,
            export_dir=export_dir,
            recorded_at=recorded_at,
            ranked_views=ranked_views,
        )
        return record, reconciliation

    def list_recent_batches(self, limit: int = 20) -> list[BatchLineageRecord]:
        """Return recent WAL-persisted feature lineage records."""
        return self._ledger.fetch_recent(limit=limit)

    def verify_export(self, batch_id: str) -> tuple[bool, str]:
        """Verify exported JSON digest integrity against WAL journal."""
        return self._ledger.verify_export_integrity(batch_id)
