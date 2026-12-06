"""WAL-backed edge cache gatekeeper preventing stale-generation and param-drift hits."""

from __future__ import annotations

import json
from typing import Any

from charging_rec_feats.core.swap_wal_db import SwapWalStore, canonical_json_digest
from charging_rec_feats.edge_cache_validator.contracts import (
    DECISION_HIT,
    DECISION_MISS_ABSENT,
    DECISION_MISS_EXPIRED,
    DECISION_MISS_PARAM_DRIFT,
    DECISION_MISS_STALE_GENERATION,
    CacheGateConfig,
    CacheKeySpec,
    CacheLookupDecision,
    CacheSweepReport,
)


class EdgeCacheGatekeeper:
    """Enforces versioned edge cache key matching and generation invalidation."""

    def __init__(self, store: SwapWalStore, config: CacheGateConfig) -> None:
        self._store = store
        self._config = config

    @staticmethod
    def build_cache_key(spec: CacheKeySpec) -> str:
        """Compute deterministic cache key incorporating generation and hyperparameter digests."""
        digest = canonical_json_digest(spec.to_dict(), length=20)
        return (
            f"swap:{spec.station_id}:g{spec.schema_generation}:"
            f"{spec.param_digest[:8]}:{spec.policy_hash[:8]}:{digest}"
        )

    def lookup(self, spec: CacheKeySpec, now_ts: int) -> CacheLookupDecision:
        """Look up a versioned cache entry and detect stale-generation / param-drift ghosts."""
        cache_key = self.build_cache_key(spec)
        with self._store.transaction() as conn:
            exact = conn.execute(
                "SELECT * FROM edge_feature_cache WHERE cache_key = ?;",
                (cache_key,),
            ).fetchone()

            if exact is not None and str(exact["status"]) == "ACTIVE":
                if int(exact["expires_at"]) <= now_ts:
                    conn.execute(
                        "UPDATE edge_feature_cache SET status = 'EXPIRED' WHERE cache_key = ?;",
                        (cache_key,),
                    )
                    return CacheLookupDecision(
                        cache_key=cache_key,
                        station_id=spec.station_id,
                        decision=DECISION_MISS_EXPIRED,
                        should_recompute=True,
                        active_generation=spec.schema_generation,
                        active_param_digest=spec.param_digest,
                        matched_generation=int(exact["schema_generation"]),
                    )
                if (
                    int(exact["schema_generation"]) == spec.schema_generation
                    and str(exact["param_digest"]) == spec.param_digest
                    and str(exact["policy_hash"]) == spec.policy_hash
                ):
                    return CacheLookupDecision(
                        cache_key=cache_key,
                        station_id=spec.station_id,
                        decision=DECISION_HIT,
                        should_recompute=False,
                        active_generation=spec.schema_generation,
                        active_param_digest=spec.param_digest,
                        matched_generation=int(exact["schema_generation"]),
                        cached_payload=json.loads(exact["payload_json"]),
                    )

            # detect active entries for the same station+window under stale generation or params.
            stale_rows = conn.execute(
                """
                SELECT cache_key, schema_generation, param_digest, policy_hash
                FROM edge_feature_cache
                WHERE station_id = ?
                  AND window_start = ?
                  AND window_end = ?
                  AND status = 'ACTIVE';
                """,
                (spec.station_id, spec.window_start, spec.window_end),
            ).fetchall()

            if stale_rows:
                stale_keys = [str(r["cache_key"]) for r in stale_rows]
                has_gen_mismatch = any(
                    int(r["schema_generation"]) != spec.schema_generation for r in stale_rows
                )
                matched_gen = int(stale_rows[0]["schema_generation"])
                if self._config.reject_stale_generation:
                    placeholders = ",".join("?" for _ in stale_keys)
                    conn.execute(
                        f"UPDATE edge_feature_cache SET status = 'INVALIDATED' "
                        f"WHERE cache_key IN ({placeholders});",
                        stale_keys,
                    )
                decision = (
                    DECISION_MISS_STALE_GENERATION
                    if has_gen_mismatch
                    else DECISION_MISS_PARAM_DRIFT
                )
                return CacheLookupDecision(
                    cache_key=cache_key,
                    station_id=spec.station_id,
                    decision=decision,
                    should_recompute=True,
                    active_generation=spec.schema_generation,
                    active_param_digest=spec.param_digest,
                    matched_generation=matched_gen,
                    invalidated_stale_count=len(stale_keys),
                )

            return CacheLookupDecision(
                cache_key=cache_key,
                station_id=spec.station_id,
                decision=DECISION_MISS_ABSENT,
                should_recompute=True,
                active_generation=spec.schema_generation,
                active_param_digest=spec.param_digest,
            )

    def put(
        self,
        spec: CacheKeySpec,
        payload: dict[str, Any],
        now_ts: int,
        ttl_sec: int | None = None,
    ) -> str:
        """Persist computed feature payload under versioned key and prune older generations for same window."""
        cache_key = self.build_cache_key(spec)
        resolved_ttl = max(1, int(ttl_sec if ttl_sec is not None else self._config.default_ttl_sec))
        expires_at = int(now_ts) + resolved_ttl
        payload_json = json.dumps(payload, sort_keys=True, ensure_ascii=False)

        with self._store.transaction() as conn:
            conn.execute(
                """
                UPDATE edge_feature_cache
                SET status = 'INVALIDATED'
                WHERE station_id = ?
                  AND window_start = ?
                  AND window_end = ?
                  AND cache_key != ?
                  AND status = 'ACTIVE';
                """,
                (spec.station_id, spec.window_start, spec.window_end, cache_key),
            )
            conn.execute(
                """
                INSERT INTO edge_feature_cache (
                    cache_key, station_id, window_start, window_end,
                    schema_generation, param_digest, policy_hash,
                    created_at, expires_at, status, payload_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'ACTIVE', ?)
                ON CONFLICT(cache_key) DO UPDATE SET
                    created_at = excluded.created_at,
                    expires_at = excluded.expires_at,
                    status = 'ACTIVE',
                    payload_json = excluded.payload_json;
                """,
                (
                    cache_key,
                    spec.station_id,
                    spec.window_start,
                    spec.window_end,
                    spec.schema_generation,
                    spec.param_digest,
                    spec.policy_hash,
                    int(now_ts),
                    expires_at,
                    payload_json,
                ),
            )
            self._enforce_capacity(conn)
        return cache_key

    def sweep_stale(
        self,
        active_generation: int,
        active_param_digest: str,
        now_ts: int,
    ) -> CacheSweepReport:
        """Invalidate all cache entries whose generation or param_digest lags behind active WAL state."""
        with self._store.transaction() as conn:
            stale_cur = conn.execute(
                """
                UPDATE edge_feature_cache
                SET status = 'INVALIDATED'
                WHERE status = 'ACTIVE'
                  AND (schema_generation != ? OR param_digest != ?);
                """,
                (active_generation, active_param_digest),
            )
            expired_cur = conn.execute(
                """
                UPDATE edge_feature_cache
                SET status = 'EXPIRED'
                WHERE status = 'ACTIVE' AND expires_at <= ?;
                """,
                (int(now_ts),),
            )
            remaining = conn.execute(
                "SELECT COUNT(*) AS cnt FROM edge_feature_cache WHERE status = 'ACTIVE';"
            ).fetchone()
            return CacheSweepReport(
                active_generation=active_generation,
                active_param_digest=active_param_digest,
                invalidated_stale_rows=int(stale_cur.rowcount),
                expired_rows_marked=int(expired_cur.rowcount),
                active_rows_remaining=int(remaining["cnt"]) if remaining else 0,
            )

    def _enforce_capacity(self, conn: Any) -> None:
        row = conn.execute("SELECT COUNT(*) AS cnt FROM edge_feature_cache;").fetchone()
        count = int(row["cnt"]) if row else 0
        overflow = count - self._config.max_entries
        if overflow <= 0:
            return
        conn.execute(
            """
            DELETE FROM edge_feature_cache
            WHERE cache_key IN (
                SELECT cache_key FROM edge_feature_cache
                ORDER BY CASE WHEN status = 'ACTIVE' THEN 1 ELSE 0 END ASC,
                         created_at ASC
                LIMIT ?
            );
            """,
            (overflow,),
        )
