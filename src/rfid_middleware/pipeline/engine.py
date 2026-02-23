"""Pipeline engine — runs tag read events through configured processing stages."""

from __future__ import annotations

from typing import Any, Callable, TypeVar

import structlog

from rfid_middleware.pipeline.base import PipelineStage, TagReadEvent

_StageT = TypeVar("_StageT")

logger = structlog.get_logger(__name__)


# ---------------------------------------------------------------------------
# Stage registry — maps type string → factory(config_dict) → PipelineStage
# ---------------------------------------------------------------------------

def _build_dedup_stage(cfg: dict) -> PipelineStage:
    from rfid_middleware.pipeline.stages.dedup import DeduplicationStage, DedupConfig

    return DeduplicationStage(config=DedupConfig(**cfg))


def _build_filter_stage(cfg: dict) -> PipelineStage:
    from rfid_middleware.pipeline.stages.filtering import FilteringStage, FilterConfig

    return FilteringStage(config=FilterConfig(**cfg))


STAGE_BUILDERS: dict[str, Callable[[dict], PipelineStage]] = {
    "dedup": _build_dedup_stage,
    "filter": _build_filter_stage,
}


# ---------------------------------------------------------------------------
# Engine
# ---------------------------------------------------------------------------

class PipelineEngine:
    """Executes a chain of processing stages on batches of tag read events."""

    def __init__(self, stages: list[PipelineStage] | None = None) -> None:
        self.stages: list[PipelineStage] = stages or []

    @classmethod
    def from_config(cls, settings) -> PipelineEngine:  # settings: PipelineSettings
        """Instantiate a PipelineEngine from a PipelineSettings object."""
        stages: list[PipelineStage] = []
        for stage_cfg in settings.stages:
            if not stage_cfg.enabled:
                logger.info("pipeline_stage_disabled", name=stage_cfg.name)
                continue

            stage_type = stage_cfg.type or stage_cfg.name
            builder = STAGE_BUILDERS.get(stage_type)
            if builder is None:
                logger.warning(
                    "unknown_pipeline_stage_type",
                    type=stage_type,
                    name=stage_cfg.name,
                )
                continue

            stage = builder(stage_cfg.config)
            stage.name = stage_cfg.name  # record the YAML-configured name on the instance
            stages.append(stage)
            logger.info(
                "pipeline_stage_registered",
                type=stage_type,
                name=stage_cfg.name,
            )

        return cls(stages=stages)

    def get_stage(self, stage_type: type[_StageT]) -> _StageT | None:
        """Return the first pipeline stage that is an instance of *stage_type*.

        Used by API route handlers to access stage-specific state (e.g., the
        aggregation stage's ``zone_map`` and ``tag_state_store``, or the
        enrichment stage's ``_cache``).  Returns ``None`` if no matching stage
        is found — callers should raise HTTP 503 in that case.
        """
        for stage in self.stages:
            if isinstance(stage, stage_type):
                return stage  # type: ignore[return-value]
        return None

    def get_stage_by_name(self, name: str) -> PipelineStage | None:
        """Return the pipeline stage whose configured ``name`` matches, or ``None``."""
        for stage in self.stages:
            if stage.name == name:
                return stage
        return None

    def get_stages_info(self) -> list[dict[str, Any]]:
        """Return introspection metadata for all pipeline stages.

        Each entry contains:
        - ``name``: configured YAML name (or class name as fallback).
        - ``type``: Python class name.
        - ``enabled``: current enabled flag (can be toggled at runtime).
        - ``config``: stage configuration as a dict (from a Pydantic model if
          the stage exposes ``config`` or ``_config``; empty dict otherwise).
        - ``stats``: live stats snapshot from ``get_stats()`` if the stage
          implements that method; empty dict otherwise.
        """
        from pydantic import BaseModel as PydanticBaseModel

        result: list[dict[str, Any]] = []
        for stage in self.stages:
            stats: dict[str, Any] = (
                stage.get_stats()  # type: ignore[attr-defined]
                if hasattr(stage, "get_stats")
                else {}
            )
            config_obj = getattr(stage, "config", None) or getattr(stage, "_config", None)
            config_dict: dict[str, Any] = {}
            if isinstance(config_obj, PydanticBaseModel):
                config_dict = config_obj.model_dump()
            result.append(
                {
                    "name": stage.name or type(stage).__name__,
                    "type": type(stage).__name__,
                    "enabled": stage.enabled,
                    "config": config_dict,
                    "stats": stats,
                }
            )
        return result

    def add_stage(self, stage: PipelineStage) -> None:
        self.stages.append(stage)

    async def start(self) -> None:
        """Call start() on all stages that implement it."""
        for stage in self.stages:
            if hasattr(stage, "start"):
                await stage.start()

    async def stop(self) -> None:
        """Call stop() on all stages that implement it."""
        for stage in self.stages:
            if hasattr(stage, "stop"):
                await stage.stop()

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        """Run events through all enabled pipeline stages in order.

        Stages with ``enabled=False`` are skipped — events flow through
        them unchanged without calling their ``process()`` method.
        """
        for stage in self.stages:
            if not stage.enabled:
                continue

            stage_name = type(stage).__name__
            before_count = len(events)
            events = await stage.process(events)
            logger.debug(
                "pipeline_stage_complete",
                stage=stage_name,
                input_count=before_count,
                output_count=len(events),
            )
            if not events:
                break
        return events
