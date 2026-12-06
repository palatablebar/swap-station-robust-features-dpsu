"""Station feature schema generation evolution and lossless legacy field bridging."""

from charging_rec_feats.station_schema_evolver.contracts import (
    BridgedSwapRecord,
    FieldBridgeRule,
    OptimisticLockConflictError,
    SchemaEvolutionRequest,
    SchemaGenerationSnapshot,
)
from charging_rec_feats.station_schema_evolver.service import StationSchemaEvolverService

__all__ = [
    "BridgedSwapRecord",
    "FieldBridgeRule",
    "OptimisticLockConflictError",
    "SchemaEvolutionRequest",
    "SchemaGenerationSnapshot",
    "StationSchemaEvolverService",
]
