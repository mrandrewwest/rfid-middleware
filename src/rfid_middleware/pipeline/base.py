"""Base types for the processing pipeline."""

from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


class EnrichmentData(BaseModel):
    """Business metadata attached to a tag read by the enrichment stage.

    ``matched=True`` indicates the EPC was found in the item master.  It is
    redundant with the parent event's ``enrichment`` field being non-None, but
    explicit for downstream consumers that receive the dict representation.

    Design note — single-model vs subclass approach:
    We add ``enrichment`` directly to ``TagReadEvent`` (progressive enrichment)
    rather than creating a separate ``EnrichedTagReadEvent`` subclass.  A
    subclass would be type-safe at the boundary but would require Union types in
    stage signatures or a ``# type: ignore`` in the engine.  The progressive
    approach keeps the pipeline typed on one event type throughout, at the cost
    of carrying a None-valued field before the enrichment stage runs.
    """

    sku: str | None = None
    product_name: str | None = None
    category: str | None = None
    description: str | None = None
    location: str | None = None
    owner: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)
    matched: bool = True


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
    enrichment: EnrichmentData | None = None
    # Populated by the aggregation stage once zone detection has run.
    # None means the read was not mapped to any configured zone.
    zone: str | None = None

    model_config = {"populate_by_name": True}


class PipelineStage(ABC):
    """Abstract base class for a processing pipeline stage."""

    #: Human-readable name set by the engine from the YAML ``name`` field.
    #: Defaults to the empty string when constructed outside of the engine.
    name: str = ""

    #: Runtime enable/disable flag.  When ``False``, the engine passes events
    #: through this stage unchanged without calling ``process()``.
    enabled: bool = True

    #: Stage type identifier used by the plugin registry and introspection.
    #: Built-in stages override this with their registry key (e.g. ``"dedup"``).
    #: Plugin stages default to ``"custom"``; override to give plugins a
    #: distinct type name visible in ``/api/v1/system/pipeline``.
    stage_type: str = "custom"

    @abstractmethod
    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        """Process a batch of tag read events. Return the (possibly filtered) events."""
        ...

    async def start(self) -> None:
        """Called when the pipeline starts. Override for setup logic."""

    async def stop(self) -> None:
        """Called when the pipeline shuts down. Override for cleanup logic."""
