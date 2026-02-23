"""Pydantic models for Impinj R700 MQTT tag read payloads."""

from __future__ import annotations

import re
from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from rfid_middleware.pipeline.base import TagReadEvent

__all__ = ["ImpinjTagReadPayload", "ImpinjTagReadBatch"]

_HEX_RE = re.compile(r"^[0-9A-Fa-f]+$")


class ImpinjTagReadPayload(BaseModel):
    """Single tag read event as published by the Impinj R700 over MQTT."""

    model_config = ConfigDict(populate_by_name=True)

    epc: str = Field(alias="epc")
    tid: str | None = Field(alias="tid", default=None)
    antenna_port: int = Field(alias="antennaPort", ge=1)
    rssi: float = Field(alias="rssi", ge=-100, le=0)
    phase_angle: float | None = Field(alias="phaseAngle", default=None)
    frequency: float | None = Field(alias="frequency", default=None)
    timestamp: datetime = Field(alias="timestamp")
    reader_name: str = Field(alias="readerName")
    gpi_states: list[dict[str, Any]] | None = Field(alias="gpiStates", default=None)

    @field_validator("epc", mode="before")
    @classmethod
    def validate_epc(cls, v: object) -> str:
        if not isinstance(v, str):
            raise ValueError("epc must be a string")
        v = v.strip().upper()
        if not v:
            raise ValueError("epc must not be empty")
        if not _HEX_RE.match(v):
            raise ValueError(f"epc contains non-hex characters: {v!r}")
        return v

    def to_tag_read_event(self) -> TagReadEvent:
        """Convert to the internal pipeline TagReadEvent."""
        return TagReadEvent(
            epc=self.epc,
            tid=self.tid,
            antenna_port=self.antenna_port,
            rssi=self.rssi,
            phase_angle=self.phase_angle,
            frequency=self.frequency,
            timestamp=self.timestamp,
            reader_name=self.reader_name,
        )


class ImpinjTagReadBatch(BaseModel):
    """Wrapper for one or more tag reads in a single MQTT message."""

    reads: list[ImpinjTagReadPayload] = Field(min_length=1)

    @model_validator(mode="before")
    @classmethod
    def coerce_to_batch(cls, data: object) -> dict[str, Any]:
        """Accept a single read dict or a list of read dicts in addition to the canonical batch form."""
        if isinstance(data, list):
            return {"reads": data}
        if isinstance(data, dict) and "reads" not in data:
            return {"reads": [data]}
        return data  # type: ignore[return-value]
