"""Welford zero-variance-safe battery feature normalization and OOD queue rejection."""

from charging_rec_feats.battery_norm_encoder.contracts import (
    EncodedStationFeatures,
    NormEncoderConfig,
    OodAlert,
    WelfordMetricState,
)
from charging_rec_feats.battery_norm_encoder.service import BatteryNormEncoderService

__all__ = [
    "BatteryNormEncoderService",
    "EncodedStationFeatures",
    "NormEncoderConfig",
    "OodAlert",
    "WelfordMetricState",
]
