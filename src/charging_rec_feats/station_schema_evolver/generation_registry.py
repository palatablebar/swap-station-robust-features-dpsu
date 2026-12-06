"""SQLite WAL generation registry with CAS optimistic locking and lossless field bridging."""

from __future__ import annotations

import json
import math
import time
from typing import Any

from charging_rec_feats.core.swap_wal_db import SwapWalStore, canonical_json_digest
from charging_rec_feats.station_schema_evolver.contracts import (
    BridgedSwapRecord,
    FieldBridgeRule,
    OptimisticLockConflictError,
    SchemaEvolutionRequest,
    SchemaGenerationSnapshot,
)

CANONICAL_METRIC_FIELDS: tuple[str, ...] = (
    "full_charged_bays",
    "queue_length",
    "queue_wait_sec",
    "swap_cycle_sec",
    "pack_soh_ratio",
    "grid_load_kw",
)

RESERVED_ENVELOPE_KEYS: frozenset[str] = frozenset(
    {
        "event_id",
        "station_id",
        "zone_id",
        "event_ts",
        "label_available_ts",
        "schema_version",
        "source_schema",
        "metrics",
    }
)

DEFAULT_BRIDGE_RULES: tuple[FieldBridgeRule, ...] = (
    FieldBridgeRule("available_packs", "full_charged_bays", 1.0, 0.0, "v1"),
    FieldBridgeRule("ready_batteries", "full_charged_bays", 1.0, 0.0, "v1"),
    FieldBridgeRule("waiting_cars", "queue_length", 1.0, 0.0, "v1"),
    FieldBridgeRule("avg_wait_min", "queue_wait_sec", 60.0, 0.0, "v1"),
    FieldBridgeRule("swap_duration_ms", "swap_cycle_sec", 0.001, 0.0, "v1"),
    FieldBridgeRule("battery_health_pct", "pack_soh_ratio", 0.01, 0.0, "v1"),
    FieldBridgeRule("power_draw_w", "grid_load_kw", 0.001, 0.0, "v1"),
    FieldBridgeRule("charged_slots", "full_charged_bays", 1.0, 0.0, "v2"),
    FieldBridgeRule("queue_wait_ms", "queue_wait_sec", 0.001, 0.0, "v2"),
)


def compute_param_digest(
    schema_version: str,
    operator_params: dict[str, Any],
    bridge_rules: tuple[FieldBridgeRule, ...],
) -> str:
    """Compute a stable digest capturing schema version, operator params, and bridge rules."""
    canonical_payload = {
        "schema_version": schema_version,
        "operator_params": operator_params,
        "bridge_rules": sorted(
            (rule.to_dict() for rule in bridge_rules),
            key=lambda item: (item["source_schema"], item["legacy_field"], item["canonical_field"]),
        ),
    }
    return canonical_json_digest(canonical_payload, length=16)


class GenerationRegistry:
    """Low-level WAL state machine for optimistic-locked schema generation evolution."""

    def __init__(self, store: SwapWalStore) -> None:
        self._store = store

    def ensure_initialized(
        self,
        initial_params: dict[str, Any],
        bridge_rules: tuple[FieldBridgeRule, ...] = DEFAULT_BRIDGE_RULES,
        schema_version: str = "v2.0",
        updated_by: str = "bootstrap",
        now_ts: int | None = None,
    ) -> SchemaGenerationSnapshot:
        """Initialize generation 1 if absent, otherwise return current active snapshot."""
        ts = int(time.time()) if now_ts is None else int(now_ts)
        with self._store.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM schema_active_state WHERE singleton_id = 1;"
            ).fetchone()
            if row is not None:
                return self._row_to_snapshot(row)

            digest = compute_param_digest(schema_version, initial_params, bridge_rules)
            params_json = json.dumps(initial_params, sort_keys=True, ensure_ascii=False)
            rules_json = json.dumps([r.to_dict() for r in bridge_rules], sort_keys=True, ensure_ascii=False)
            conn.execute(
                """
                INSERT INTO schema_active_state (
                    singleton_id, generation, schema_version, param_digest,
                    operator_params_json, bridge_rules_json, updated_by, updated_at
                ) VALUES (1, 1, ?, ?, ?, ?, ?, ?);
                """,
                (schema_version, digest, params_json, rules_json, updated_by, ts),
            )
            conn.execute(
                """
                INSERT INTO schema_generation_history (
                    generation, schema_version, param_digest,
                    operator_params_json, bridge_rules_json, change_note, updated_by, updated_at
                ) VALUES (1, ?, ?, ?, ?, ?, ?, ?);
                """,
                (schema_version, digest, params_json, rules_json, "initial bootstrap", updated_by, ts),
            )
            created = conn.execute(
                "SELECT * FROM schema_active_state WHERE singleton_id = 1;"
            ).fetchone()
            return self._row_to_snapshot(created)

    def get_active_snapshot(self) -> SchemaGenerationSnapshot:
        with self._store.read_connection() as conn:
            row = conn.execute(
                "SELECT * FROM schema_active_state WHERE singleton_id = 1;"
            ).fetchone()
            if row is None:
                raise RuntimeError("Schema generation registry is not initialized.")
            return self._row_to_snapshot(row)

    def evolve_cas(self, request: SchemaEvolutionRequest) -> SchemaGenerationSnapshot:
        """Advance generation using SQLite WAL compare-and-swap on expected_generation."""
        ts = int(time.time()) if request.updated_at is None else int(request.updated_at)
        with self._store.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM schema_active_state WHERE singleton_id = 1;"
            ).fetchone()
            if row is None:
                raise RuntimeError("Cannot evolve before schema registry initialization.")

            current_gen = int(row["generation"])
            if current_gen != request.expected_generation:
                raise OptimisticLockConflictError(
                    expected_generation=request.expected_generation,
                    actual_generation=current_gen,
                    detail="stale caller rejected before write",
                )

            existing_rules = tuple(
                FieldBridgeRule.from_dict(item) for item in json.loads(row["bridge_rules_json"])
            )
            merged_rules = self._merge_bridge_rules(existing_rules, request.bridge_rules)
            next_gen = current_gen + 1
            digest = compute_param_digest(request.schema_version, request.operator_params, merged_rules)
            params_json = json.dumps(request.operator_params, sort_keys=True, ensure_ascii=False)
            rules_json = json.dumps([r.to_dict() for r in merged_rules], sort_keys=True, ensure_ascii=False)

            cursor = conn.execute(
                """
                UPDATE schema_active_state
                SET generation = ?,
                    schema_version = ?,
                    param_digest = ?,
                    operator_params_json = ?,
                    bridge_rules_json = ?,
                    updated_by = ?,
                    updated_at = ?
                WHERE singleton_id = 1 AND generation = ?;
                """,
                (
                    next_gen,
                    request.schema_version,
                    digest,
                    params_json,
                    rules_json,
                    request.updated_by,
                    ts,
                    request.expected_generation,
                ),
            )
            if cursor.rowcount != 1:
                raise OptimisticLockConflictError(
                    expected_generation=request.expected_generation,
                    actual_generation=current_gen,
                    detail="concurrent WAL write invalidated CAS predicate",
                )

            conn.execute(
                """
                INSERT INTO schema_generation_history (
                    generation, schema_version, param_digest,
                    operator_params_json, bridge_rules_json, change_note, updated_by, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    next_gen,
                    request.schema_version,
                    digest,
                    params_json,
                    rules_json,
                    request.change_note or f"evolve to {request.schema_version}",
                    request.updated_by,
                    ts,
                ),
            )
            updated = conn.execute(
                "SELECT * FROM schema_active_state WHERE singleton_id = 1;"
            ).fetchone()
            return self._row_to_snapshot(updated)

    def list_history(self) -> list[dict[str, Any]]:
        with self._store.read_connection() as conn:
            rows = conn.execute(
                "SELECT * FROM schema_generation_history ORDER BY generation ASC;"
            ).fetchall()
            result: list[dict[str, Any]] = []
            for row in rows:
                result.append(
                    {
                        "generation": int(row["generation"]),
                        "schema_version": str(row["schema_version"]),
                        "param_digest": str(row["param_digest"]),
                        "operator_params": json.loads(row["operator_params_json"]),
                        "change_note": str(row["change_note"]),
                        "updated_by": str(row["updated_by"]),
                        "updated_at": int(row["updated_at"]),
                    }
                )
            return result

    @staticmethod
    def bridge_payload(
        raw_event: dict[str, Any],
        snapshot: SchemaGenerationSnapshot,
    ) -> BridgedSwapRecord:
        """Bridge legacy/current telemetry into canonical metrics without dropping unknown fields."""
        event_id = str(raw_event.get("event_id") or "").strip()
        station_id = str(raw_event.get("station_id") or "").strip()
        zone_id = str(raw_event.get("zone_id") or "unknown-zone").strip()
        if not event_id or not station_id:
            raise ValueError("Swap telemetry event requires non-empty event_id and station_id.")

        event_ts = int(raw_event["event_ts"])
        label_available_ts = int(raw_event.get("label_available_ts", event_ts))
        source_schema = str(raw_event.get("schema_version") or raw_event.get("source_schema") or "v2")

        raw_metrics: dict[str, Any] = {}
        nested = raw_event.get("metrics")
        if isinstance(nested, dict):
            raw_metrics.update(nested)
        for key, value in raw_event.items():
            if key not in RESERVED_ENVELOPE_KEYS and key not in raw_metrics:
                raw_metrics[key] = value

        rule_by_legacy = {rule.legacy_field: rule for rule in snapshot.bridge_rules}
        canonical_metrics: dict[str, float] = {}
        bridged_fields: dict[str, str] = {}
        extra_attributes: dict[str, Any] = {}

        # Canonical fields take direct precedence when present.
        for field_name in CANONICAL_METRIC_FIELDS:
            if field_name in raw_metrics and raw_metrics[field_name] is not None:
                canonical_metrics[field_name] = _coerce_numeric(raw_metrics[field_name])

        # Apply lossless unit-aware bridge rules for legacy keys if canonical field absent.
        for key, value in sorted(raw_metrics.items()):
            if key in CANONICAL_METRIC_FIELDS:
                continue
            rule = rule_by_legacy.get(key)
            if rule is not None and value is not None:
                if rule.canonical_field not in canonical_metrics:
                    canonical_metrics[rule.canonical_field] = rule.apply(_coerce_numeric(value))
                    bridged_fields[rule.canonical_field] = (
                        f"{rule.legacy_field}*{rule.scale_factor}+{rule.offset}"
                    )
                else:
                    extra_attributes[f"legacy_shadow_{key}"] = value
            else:
                extra_attributes[key] = value

        return BridgedSwapRecord(
            event_id=event_id,
            station_id=station_id,
            zone_id=zone_id,
            event_ts=event_ts,
            label_available_ts=label_available_ts,
            source_schema=source_schema,
            schema_generation=snapshot.generation,
            param_digest=snapshot.param_digest,
            metrics=canonical_metrics,
            bridged_fields=bridged_fields,
            extra_attributes=extra_attributes,
        )

    @staticmethod
    def _merge_bridge_rules(
        existing: tuple[FieldBridgeRule, ...],
        additions: tuple[FieldBridgeRule, ...],
    ) -> tuple[FieldBridgeRule, ...]:
        merged = {rule.legacy_field: rule for rule in existing}
        for rule in additions:
            merged[rule.legacy_field] = rule
        return tuple(merged[key] for key in sorted(merged))

    @staticmethod
    def _row_to_snapshot(row: Any) -> SchemaGenerationSnapshot:
        return SchemaGenerationSnapshot(
            generation=int(row["generation"]),
            schema_version=str(row["schema_version"]),
            param_digest=str(row["param_digest"]),
            operator_params=json.loads(row["operator_params_json"]),
            bridge_rules=tuple(
                FieldBridgeRule.from_dict(item) for item in json.loads(row["bridge_rules_json"])
            ),
            updated_by=str(row["updated_by"]),
            updated_at=int(row["updated_at"]),
        )


def _coerce_numeric(raw: Any) -> float:
    if isinstance(raw, bool):
        raise ValueError("Boolean is not a valid numeric swap metric.")
    value = float(raw)
    if math.isnan(value) or math.isinf(value):
        return value
    return round(value, 6)
