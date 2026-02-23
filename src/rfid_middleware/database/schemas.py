"""Pydantic v2 schemas for the database layer — API and repository layer."""

from __future__ import annotations

import re
import uuid
from datetime import datetime
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

if TYPE_CHECKING:
    from rfid_middleware.pipeline.base import TagReadEvent

_HEX_RE = re.compile(r"^[0-9A-Fa-f]+$")


class ItemMasterCreate(BaseModel):
    """Schema for creating a new item_master record."""

    epc: str
    tid: str | None = None
    sku: str | None = None
    product_name: str | None = None
    category: str | None = None
    description: str | None = None
    location: str | None = None
    owner: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)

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


class ItemMasterUpdate(BaseModel):
    """Schema for partial updates to an item_master record.

    All fields are optional. Use model_dump(exclude_unset=True) to get only
    the fields that were explicitly provided (distinguishes "not sent" from
    "explicitly set to null").
    """

    tid: str | None = None
    sku: str | None = None
    product_name: str | None = None
    category: str | None = None
    description: str | None = None
    location: str | None = None
    owner: str | None = None
    metadata: dict[str, Any] | None = None
    is_active: bool | None = None


class ItemMasterResponse(BaseModel):
    """Schema for returning an item_master record to callers."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    epc: str
    tid: str | None
    sku: str | None
    product_name: str | None
    category: str | None
    description: str | None
    location: str | None
    owner: str | None
    metadata: dict[str, Any] | None = Field(alias="metadata_")
    is_active: bool
    created_at: datetime
    updated_at: datetime

    model_config = ConfigDict(from_attributes=True, populate_by_name=True)


class ZoneEventCreate(BaseModel):
    """Schema for inserting a zone entry / exit / transition event into zone_events.

    All fields except ``event_type``, ``epc``, and ``timestamp`` are optional because
    different event types carry different data (e.g., ``dwell_seconds`` is only
    populated on exit / transition events).
    """

    event_type: str
    epc: str
    zone: str | None = None
    from_zone: str | None = None
    to_zone: str | None = None
    dwell_seconds: float | None = None
    read_count: int | None = None
    rssi: float | None = None
    reader_name: str | None = None
    antenna_port: int | None = None
    enrichment_data: dict[str, Any] | None = None
    timestamp: datetime


class ItemMasterBulkImport(BaseModel):
    """Schema for bulk-importing item_master records."""

    items: list[ItemMasterCreate]


class TagReadCreate(BaseModel):
    """Schema for inserting a processed tag read event into tag_read_records.

    Excludes server-generated columns: id, pipeline_timestamp, created_at.
    """

    epc: str
    tid: str | None = None
    reader_name: str
    antenna_port: int
    rssi: float
    phase_angle: float | None = None
    frequency: float | None = None
    read_timestamp: datetime
    zone: str | None = None
    # Denormalised enrichment fields
    sku: str | None = None
    product_name: str | None = None
    category: str | None = None
    enrichment_data: dict[str, Any] | None = None

    @staticmethod
    def from_tag_read_event(event: TagReadEvent) -> TagReadCreate:
        """Convert a pipeline TagReadEvent into a TagReadCreate ready for insertion.

        Extracts denormalised enrichment fields (sku, product_name, category) and
        serialises the full EnrichmentData to enrichment_data if present.  The
        zone field is taken from the event if set by a downstream aggregation stage
        (``getattr`` guard since TagReadEvent does not declare it).
        """
        sku: str | None = None
        product_name: str | None = None
        category: str | None = None
        enrichment_data: dict[str, Any] | None = None

        if event.enrichment is not None:
            sku = event.enrichment.sku
            product_name = event.enrichment.product_name
            category = event.enrichment.category
            enrichment_data = event.enrichment.model_dump()

        return TagReadCreate(
            epc=event.epc,
            tid=event.tid,
            reader_name=event.reader_name,
            antenna_port=event.antenna_port,
            rssi=event.rssi,
            phase_angle=event.phase_angle,
            frequency=event.frequency,
            read_timestamp=event.timestamp,
            zone=getattr(event, "zone", None),
            sku=sku,
            product_name=product_name,
            category=category,
            enrichment_data=enrichment_data,
        )
