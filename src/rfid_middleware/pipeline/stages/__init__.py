"""Pipeline processing stages."""

from __future__ import annotations

from rfid_middleware.pipeline.stages.dedup import DeduplicationStage, DedupConfig
from rfid_middleware.pipeline.stages.filtering import (
    AntennaPortRule,
    EpcPatternRule,
    FilterConfig,
    FilteringStage,
    FilterRule,
    ReaderNameRule,
    RssiThresholdRule,
    TimeWindowRule,
)

__all__ = [
    "DeduplicationStage",
    "DedupConfig",
    "FilteringStage",
    "FilterConfig",
    "FilterRule",
    "EpcPatternRule",
    "RssiThresholdRule",
    "AntennaPortRule",
    "ReaderNameRule",
    "TimeWindowRule",
]
