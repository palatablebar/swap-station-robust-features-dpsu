"""Service facade for station feature schema generation evolution and bridging."""

from __future__ import annotations

from typing import Any, Sequence

from charging_rec_feats.core.swap_wal_db import SwapWalStore
from charging_rec_feats.station_schema_evolver.contracts import (
    BridgedSwapRecord,
    FieldBridgeRule,
    SchemaEvolutionRequest,
    SchemaGenerationSnapshot,
)
from charging_rec_feats.station_schema_evolver.generation_registry import (
    DEFAULT_BRIDGE_RULES,
    GenerationRegistry,
)


class StationSchemaEvolverService:
    """High-level coordinator for WAL-backed operator schema generations and bridging."""

    def __init__(
        self,
        store: SwapWalStore,
        policy: dict[str, Any] | None = None,
    ) -> None:
        self._store = store
        self._policy = policy or {}
        self._registry = GenerationRegistry(store)
        self._bootstrap_if_needed()

    def _bootstrap_if_needed(self) -> None:
        window_cfg = self._policy.get("window", {})
        norm_cfg = self._policy.get("normalization", {})
        fence_cfg = self._policy.get("leakage_fence", {})
        initial_params = {
            "window_sec": int(window_cfg.get("default_window_sec", 900)),
            "ood_z_threshold": float(norm_cfg.get("ood_z_threshold", 5.0)),
            "min_variance_floor": float(norm_cfg.get("min_variance_floor", 1e-9)),
            "strict_half_open": bool(window_cfg.get("strict_half_open", True)),
            "allow_boundary_equal": bool(fence_cfg.get("allow_boundary_equal", False)),
            "policy_version": str(self._policy.get("policy_version", "2026.12-swap-v2")),
        }
        self._registry.ensure_initialized(
            initial_params=initial_params,
            bridge_rules=DEFAULT_BRIDGE_RULES,
            schema_version="v2.0",
            updated_by="policy-bootstrap",
        )

    def current_snapshot(self) -> SchemaGenerationSnapshot:
        """Return the active WAL operator schema generation snapshot."""
        return self._registry.get_active_snapshot()

    def evolve_generation(
        self,
        expected_generation: int,
        schema_version: str,
        operator_params: dict[str, Any],
        extra_bridge_rules: Sequence[FieldBridgeRule] = (),
        change_note: str = "",
        updated_by: str = "operator-cli",
        updated_at: int | None = None,
    ) -> SchemaGenerationSnapshot:
        """Advance operator schema generation with optimistic lock CAS check."""
        merged_params = dict(self.current_snapshot().operator_params)
        merged_params.update(operator_params)
        req = SchemaEvolutionRequest(
            expected_generation=expected_generation,
            schema_version=schema_version,
            operator_params=merged_params,
            bridge_rules=tuple(extra_bridge_rules),
            change_note=change_note,
            updated_by=updated_by,
            updated_at=updated_at,
        )
        return self._registry.evolve_cas(req)

    def bridge_event(
        self,
        raw_event: dict[str, Any],
        snapshot: SchemaGenerationSnapshot | None = None,
    ) -> BridgedSwapRecord:
        """Bridge a single raw station telemetry payload into canonical schema."""
        active = snapshot or self.current_snapshot()
        return self._registry.bridge_payload(raw_event, active)

    def bridge_batch(
        self,
        raw_events: Sequence[dict[str, Any]],
        snapshot: SchemaGenerationSnapshot | None = None,
    ) -> list[BridgedSwapRecord]:
        """Bridge a sequence of raw station telemetry payloads deterministically."""
        active = snapshot or self.current_snapshot()
        return [self._registry.bridge_payload(event, active) for event in raw_events]

    def history(self) -> list[dict[str, Any]]:
        """Return chronological WAL schema evolution audit history."""
        return self._registry.list_history()
