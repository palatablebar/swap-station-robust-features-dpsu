"""M8 entry-adjudicated guidance ranking: missing-mask preservation, single-anomaly
resilience vs whole-station fallback, and queue-trend / bay-pressure order signals."""

from charging_rec_feats.guidance_ranking.contracts import (
    ANOMALY_MODE_PARTIAL_CONFIDENCE,
    ANOMALY_MODE_STATION_FALLBACK,
    ANOMALY_MODES,
    GUIDANCE_CANONICAL_FIELDS,
    GuidanceRankingBatch,
    GuidanceRankingConfig,
    FieldAnomaly,
    RankedRecommendation,
    ReadingQualityReport,
    normalize_anomaly_mode,
)
from charging_rec_feats.guidance_ranking.quality_scanner import ReadingQualityScanner
from charging_rec_feats.guidance_ranking.ranker import (
    GuidanceRanker,
    compute_bay_pressure,
    compute_guidance_score,
)
from charging_rec_feats.guidance_ranking.service import GuidanceRankingService

__all__ = [
    "ANOMALY_MODE_PARTIAL_CONFIDENCE",
    "ANOMALY_MODE_STATION_FALLBACK",
    "ANOMALY_MODES",
    "GUIDANCE_CANONICAL_FIELDS",
    "FieldAnomaly",
    "GuidanceRanker",
    "GuidanceRankingBatch",
    "GuidanceRankingConfig",
    "GuidanceRankingService",
    "RankedRecommendation",
    "ReadingQualityReport",
    "ReadingQualityScanner",
    "compute_bay_pressure",
    "compute_guidance_score",
    "normalize_anomaly_mode",
]
