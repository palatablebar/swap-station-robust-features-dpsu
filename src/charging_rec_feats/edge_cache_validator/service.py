"""Service facade for generation-bound edge feature cache validation."""

from __future__ import annotations

from typing import Any

from charging_rec_feats.core.swap_wal_db import SwapWalStore, canonical_json_digest
from charging_rec_feats.edge_cache_validator.cache_gatekeeper import EdgeCacheGatekeeper
from charging_rec_feats.edge_cache_validator.contracts import (
    CacheGateConfig,
    CacheKeySpec,
    CacheLookupDecision,
    CacheSweepReport,
)
from charging_rec_feats.station_schema_evolver.contracts import SchemaGenerationSnapshot


class EdgeCacheValidatorService:
    """Coordinates generation-aware cache lookup, write-through, and invalidation sweeps."""

    def __init__(
        self,
        store: SwapWalStore,
        policy: dict[str, Any] | None = None,
    ) -> None:
        self._store = store
        self._policy = policy or {}
        self._config = CacheGateConfig.from_policy(self._policy)
        self._policy_hash = canonical_json_digest(self._policy, length=12)
        self._gatekeeper = EdgeCacheGatekeeper(store, self._config)

    @property
    def policy_hash(self) -> str:
        return self._policy_hash

    def make_key_spec(
        self,
        station_id: str,
        window_start: int,
        window_end: int,
        snapshot: SchemaGenerationSnapshot,
        policy_hash_override: str | None = None,
    ) -> CacheKeySpec:
        """Build a versioned CacheKeySpec bound to active schema generation and policy hash."""
        return CacheKeySpec(
            station_id=station_id,
            window_start=window_start,
            window_end=window_end,
            schema_generation=snapshot.generation,
            param_digest=snapshot.param_digest,
            policy_hash=policy_hash_override or self._policy_hash,
        )

    def check_cache(
        self,
        station_id: str,
        window_start: int,
        window_end: int,
        snapshot: SchemaGenerationSnapshot,
        now_ts: int,
        policy_hash_override: str | None = None,
    ) -> CacheLookupDecision:
        """Evaluate whether cached station features can be served or must be recomputed."""
        spec = self.make_key_spec(
            station_id=station_id,
            window_start=window_start,
            window_end=window_end,
            snapshot=snapshot,
            policy_hash_override=policy_hash_override,
        )
        return self._gatekeeper.lookup(spec, now_ts=now_ts)

    def store_entry(
        self,
        station_id: str,
        window_start: int,
        window_end: int,
        snapshot: SchemaGenerationSnapshot,
        payload: dict[str, Any],
        now_ts: int,
        ttl_sec: int | None = None,
        policy_hash_override: str | None = None,
    ) -> str:
        """Store newly computed station features under generation-bound cache key."""
        spec = self.make_key_spec(
            station_id=station_id,
            window_start=window_start,
            window_end=window_end,
            snapshot=snapshot,
            policy_hash_override=policy_hash_override,
        )
        return self._gatekeeper.put(spec, payload=payload, now_ts=now_ts, ttl_sec=ttl_sec)

    def invalidate_for_snapshot(
        self,
        snapshot: SchemaGenerationSnapshot,
        now_ts: int,
    ) -> CacheSweepReport:
        """Sweep and invalidate all entries not matching the active schema generation/digest."""
        return self._gatekeeper.sweep_stale(
            active_generation=snapshot.generation,
            active_param_digest=snapshot.param_digest,
            now_ts=now_ts,
        )

    def cache_stats(self) -> dict[str, int]:
        """Summarize edge cache row counts grouped by status."""
        with self._store.read_connection() as conn:
            rows = conn.execute(
                "SELECT status, COUNT(*) AS cnt FROM edge_feature_cache GROUP BY status;"
            ).fetchall()
            stats = {"ACTIVE": 0, "INVALIDATED": 0, "EXPIRED": 0}
            for row in rows:
                stats[str(row["status"])] = int(row["cnt"])
            return stats
