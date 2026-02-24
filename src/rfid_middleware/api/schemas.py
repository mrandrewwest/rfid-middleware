"""Shared Pydantic v2 response schemas for the RFID Middleware API.

These schemas are consumed by multiple route modules to ensure consistent
pagination, error, and entity representations across the entire API surface.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, Generic, Literal, TypeVar

from pydantic import BaseModel, ConfigDict

from rfid_middleware.pipeline.base import EnrichmentData

T = TypeVar("T")


class PaginatedResponse(BaseModel, Generic[T]):
    """Generic paginated response envelope used by list endpoints."""

    items: list[T]
    total: int
    skip: int
    limit: int
    has_more: bool


class TagReadResponse(BaseModel):
    """A single tag read record returned from the query API."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    epc: str
    tid: str | None
    reader_name: str
    antenna_port: int
    rssi: float
    phase_angle: float | None
    frequency: float | None
    read_timestamp: datetime
    zone: str | None
    sku: str | None
    product_name: str | None
    category: str | None
    enrichment_data: dict[str, Any] | None
    pipeline_timestamp: datetime


class ZoneEventResponse(BaseModel):
    """A single zone transition or dwell event."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    event_type: str
    epc: str
    zone: str | None
    from_zone: str | None
    to_zone: str | None
    dwell_seconds: float | None
    read_count: int | None
    rssi: float | None
    reader_name: str | None
    antenna_port: int | None
    enrichment_data: dict[str, Any] | None
    timestamp: datetime


class TagPresenceResponse(BaseModel):
    """A tag currently present in a zone (live state from the aggregation stage)."""

    epc: str
    zone: str
    entered_at: datetime
    last_seen_at: datetime
    dwell_seconds: float
    read_count: int
    last_rssi: float
    sku: str | None
    product_name: str | None


class ZoneStatusResponse(BaseModel):
    """Live occupancy status for a single zone.

    ``tags`` is omitted from list responses and included when the caller
    requests zone detail (``?detail=true`` or a ``/{zone}`` endpoint).
    """

    zone: str
    zone_type: str
    description: str | None
    active_tag_count: int
    tags: list[TagPresenceResponse] | None = None


class TagTrackResponse(BaseModel):
    """Full tracking context for a single EPC — current location plus history."""

    epc: str
    current_zone: str | None
    current_dwell_seconds: float | None
    enrichment: EnrichmentData | None
    recent_reads: list[TagReadResponse]
    zone_history: list[ZoneEventResponse]


class HourlyEntryCount(BaseModel):
    """Entry count for a single hour-of-day bucket (0–23 UTC)."""

    hour: int
    count: int


class ZoneAnalyticsResponse(BaseModel):
    """Aggregated analytics for a zone over a configurable time window."""

    zone: str
    period: str
    since: datetime
    until: datetime
    total_entries: int
    total_exits: int
    unique_tags: int
    avg_dwell_seconds: float
    min_dwell_seconds: float
    max_dwell_seconds: float
    p50_dwell_seconds: float
    p90_dwell_seconds: float
    p99_dwell_seconds: float
    entries_by_hour: list[HourlyEntryCount]
    peak_occupancy: int
    avg_occupancy: float


class PipelineStatsResponse(BaseModel):
    """Stats snapshot for a single pipeline stage."""

    stage_name: str
    stats: dict[str, Any]


class SystemStatusResponse(BaseModel):
    """Aggregated health and throughput metrics for the whole system."""

    status: Literal["healthy", "degraded", "unhealthy"]
    uptime_seconds: float
    mqtt_connected: bool
    database_connected: bool
    pipeline_stages: list[PipelineStatsResponse]
    buffer_utilization: float
    active_tags: int
    tags_per_second: float
    version: str


class PluginResponse(BaseModel):
    """Runtime metadata for a single loaded plugin."""

    name: str
    class_name: str
    source: str
    enabled: bool
    status: Literal["active", "disabled", "error"]
    loaded_at: datetime
    error: str | None
    event_count: int
    config: dict[str, Any]


class PluginStatsResponse(BaseModel):
    """Processing statistics for a single plugin stage."""

    name: str
    events_processed: int
    events_passed: int
    events_filtered: int
    errors: int
    avg_process_time_ms: float
    last_error: str | None
    last_error_at: datetime | None


class ErrorResponse(BaseModel):
    """Standard error body returned on 4xx / 5xx responses."""

    detail: str
    error_code: str | None = None
