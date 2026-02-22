"""Base types for the processing pipeline."""

from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import datetime

from pydantic import BaseModel, Field


class TagReadEvent(BaseModel):
    """A single RFID tag read event from an Impinj R700 reader."""

    epc: str
    tid: str | None = None
    antenna_port: int = Field(alias="antennaPort", default=1)
    rssi: float = 0.0
    phase_angle: float | None = Field(alias="phaseAngle", default=None)
    frequency: float | None = None
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    reader_name: str = Field(alias="readerName", default="unknown")

    model_config = {"populate_by_name": True}


class PipelineStage(ABC):
    """Abstract base class for a processing pipeline stage."""

    @abstractmethod
    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        """Process a batch of tag read events. Return the (possibly filtered) events."""
        ...
