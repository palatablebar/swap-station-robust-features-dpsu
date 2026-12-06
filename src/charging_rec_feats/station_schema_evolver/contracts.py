"""Contracts for swap station feature schema evolution and legacy bridging."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class OptimisticLockConflictError(RuntimeError):
    """Raised when a schema evolution CAS update sees a stale expected_generation."""

    def __init__(self, expected_generation: int, actual_generation: int, detail: str = "") -> None:
        self.expected_generation = expected_generation
        self.actual_generation = actual_generation
        msg = (
            f"Optimistic lock conflict: expected generation {expected_generation}, "
            f"but WAL state is at generation {actual_generation}"
        )
        if detail:
            msg = f"{msg} ({detail})"
        super().__init__(msg)


@dataclass(frozen=True)
class FieldBridgeRule:
    """Lossless unit-aware mapping from a legacy telemetry field to a canonical field."""

    legacy_field: str
    canonical_field: str
    scale_factor: float = 1.0
    offset: float = 0.0
    source_schema: str = "v1"

    def apply(self, raw_value: float) -> float:
        return (float(raw_value) * self.scale_factor) + self.offset

    def to_dict(self) -> dict[str, Any]:
        return {
            "legacy_field": self.legacy_field,
            "canonical_field": self.canonical_field,
            "scale_factor": self.scale_factor,
            "offset": self.offset,
            "source_schema": self.source_schema,
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "FieldBridgeRule":
        return cls(
            legacy_field=str(payload["legacy_field"]),
            canonical_field=str(payload["canonical_field"]),
            scale_factor=float(payload.get("scale_factor", 1.0)),
            offset=float(payload.get("offset", 0.0)),
            source_schema=str(payload.get("source_schema", "v1")),
        )


@dataclass(frozen=True)
class SchemaGenerationSnapshot:
    """Immutable view of the active feature operator schema generation."""

    generation: int
    schema_version: str
    param_digest: str
    operator_params: dict[str, Any]
    bridge_rules: tuple[FieldBridgeRule, ...]
    updated_by: str
    updated_at: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "generation": self.generation,
            "schema_version": self.schema_version,
            "param_digest": self.param_digest,
            "operator_params": dict(self.operator_params),
            "bridge_rules": [rule.to_dict() for rule in self.bridge_rules],
            "updated_by": self.updated_by,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class SchemaEvolutionRequest:
    """Optimistic-locked request to advance operator schema generation."""

    expected_generation: int
    schema_version: str
    operator_params: dict[str, Any]
    bridge_rules: tuple[FieldBridgeRule, ...] = ()
    change_note: str = ""
    updated_by: str = "operator-cli"
    updated_at: int | None = None


@dataclass(frozen=True)
class BridgedSwapRecord:
    """Normalized swap station event after lossless legacy schema bridging."""

    event_id: str
    station_id: str
    zone_id: str
    event_ts: int
    label_available_ts: int
    source_schema: str
    schema_generation: int
    param_digest: str
    metrics: dict[str, float]
    bridged_fields: dict[str, str] = field(default_factory=dict)
    extra_attributes: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "station_id": self.station_id,
            "zone_id": self.zone_id,
            "event_ts": self.event_ts,
            "label_available_ts": self.label_available_ts,
            "source_schema": self.source_schema,
            "schema_generation": self.schema_generation,
            "param_digest": self.param_digest,
            "metrics": dict(self.metrics),
            "bridged_fields": dict(self.bridged_fields),
            "extra_attributes": dict(self.extra_attributes),
        }
