"""Pipeline engine — runs tag read events through configured processing stages."""

from __future__ import annotations

import structlog

from rfid_middleware.pipeline.base import PipelineStage, TagReadEvent

logger = structlog.get_logger(__name__)


class PipelineEngine:
    """Executes a chain of processing stages on batches of tag read events."""

    def __init__(self, stages: list[PipelineStage] | None = None) -> None:
        self.stages: list[PipelineStage] = stages or []

    def add_stage(self, stage: PipelineStage) -> None:
        self.stages.append(stage)

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        """Run events through all pipeline stages in order."""
        for stage in self.stages:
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
