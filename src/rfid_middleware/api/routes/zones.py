"""Zone status, event history, and analytics endpoints."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Literal

from fastapi import APIRouter, Depends, HTTPException, Query

from rfid_middleware.api.dependencies import (
    PaginationParams,
    TimeRangeParams,
    get_pipeline_engine,
    get_zone_event_repo,
)
from rfid_middleware.api.schemas import (
    HourlyEntryCount,
    PaginatedResponse,
    TagPresenceResponse,
    ZoneAnalyticsResponse,
    ZoneEventResponse,
    ZoneStatusResponse,
)
from rfid_middleware.database.models import ZoneEventRecord
from rfid_middleware.database.repositories.zone_events import ZoneEventRepository
from rfid_middleware.pipeline.engine import PipelineEngine

if TYPE_CHECKING:
    from rfid_middleware.pipeline.stages.aggregation.stage import AggregationStage

router = APIRouter(prefix="/api/v1/zones", tags=["zones"])


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _get_aggregation_stage(engine: PipelineEngine) -> AggregationStage:
    """Return the AggregationStage from the pipeline, or raise HTTP 503."""
    from rfid_middleware.pipeline.stages.aggregation.stage import AggregationStage

    stage: AggregationStage | None = engine.get_stage(AggregationStage)
    if stage is None:
        raise HTTPException(
            status_code=503,
            detail="Aggregation stage not initialized",
        )
    return stage


def _to_zone_event_response(record: ZoneEventRecord) -> ZoneEventResponse:
    return ZoneEventResponse.model_validate(record)


# ---------------------------------------------------------------------------
# GET /api/v1/zones
# ---------------------------------------------------------------------------


@router.get("", response_model=list[ZoneStatusResponse])
async def list_zones(
    engine: PipelineEngine = Depends(get_pipeline_engine),
) -> list[ZoneStatusResponse]:
    """Return live status for all configured zones.

    Reads the zone configuration from the in-memory ``ZoneMap`` and live tag
    counts from the ``TagStateStore`` on the aggregation stage.  No database
    queries are made; this endpoint is fast and suitable for frequent polling.

    An empty list is returned if no zones are configured (i.e., the aggregation
    stage has an empty ``zones`` config list).
    """
    stage = _get_aggregation_stage(engine)
    return [
        ZoneStatusResponse(
            zone=z.name,
            zone_type=z.zone_type,
            description=z.description,
            active_tag_count=stage.tag_state_store.count_by_zone(z.name),
        )
        for z in stage.zone_map.all_zones()
    ]


# ---------------------------------------------------------------------------
# GET /api/v1/zones/{zone_name}
# ---------------------------------------------------------------------------


@router.get("/{zone_name}", response_model=ZoneStatusResponse)
async def get_zone(
    zone_name: str,
    engine: PipelineEngine = Depends(get_pipeline_engine),
) -> ZoneStatusResponse:
    """Return detailed live status for a single zone, including the full tag list.

    The ``tags`` array is populated with every tag currently present in the zone
    according to the in-memory ``TagStateStore``.  Dwell time is calculated from
    the tag's ``entered_at`` timestamp at request time.

    Returns HTTP 404 if *zone_name* is not in the configured zone map.
    """
    stage = _get_aggregation_stage(engine)

    zone_cfg = stage.zone_map.get(zone_name)
    if zone_cfg is None:
        raise HTTPException(
            status_code=404,
            detail=f"Zone {zone_name!r} not found",
        )

    presences = stage.tag_state_store.get_by_zone(zone_name)
    tags = [
        TagPresenceResponse(
            epc=p.epc,
            zone=p.zone,
            entered_at=p.entered_at,
            last_seen_at=p.last_seen_at,
            dwell_seconds=p.dwell_seconds,
            read_count=p.read_count,
            last_rssi=p.last_rssi,
            sku=p.sku,
            product_name=p.product_name,
        )
        for p in presences
    ]
    return ZoneStatusResponse(
        zone=zone_cfg.name,
        zone_type=zone_cfg.zone_type,
        description=zone_cfg.description,
        active_tag_count=len(tags),
        tags=tags,
    )


# ---------------------------------------------------------------------------
# GET /api/v1/zones/{zone_name}/events
# ---------------------------------------------------------------------------


@router.get("/{zone_name}/events", response_model=PaginatedResponse[ZoneEventResponse])
async def list_zone_events(
    zone_name: str,
    event_type: str | None = Query(
        None,
        description=(
            "Filter by event type: 'zone_entry', 'zone_exit', or 'zone_transition'."
            "  Omit to return all event types."
        ),
    ),
    engine: PipelineEngine = Depends(get_pipeline_engine),
    pagination: PaginationParams = Depends(),
    time_range: TimeRangeParams = Depends(),
    repo: ZoneEventRepository = Depends(get_zone_event_repo),
) -> PaginatedResponse[ZoneEventResponse]:
    """Return historical zone events for *zone_name*, newest first.

    Reads from the ``zone_events`` TimescaleDB hypertable persisted by the
    aggregation stage.  Use ``since`` / ``until`` to bound the query to a
    specific window — strongly recommended for high-volume zones as TimescaleDB
    can chunk-prune the scan.

    The aggregation stage must be wired and running; otherwise HTTP 503 is
    returned (the zone_events table may still contain historical data but the
    zone name is validated against the live zone map).
    """
    stage = _get_aggregation_stage(engine)
    if stage.zone_map.get(zone_name) is None:
        raise HTTPException(status_code=404, detail=f"Zone {zone_name!r} not found")

    records, total = await repo.get_events_by_zone(
        zone=zone_name,
        event_type=event_type,
        since=time_range.since,
        until=time_range.until,
        skip=pagination.skip,
        limit=pagination.limit,
        include_count=True,
    )
    items = [_to_zone_event_response(r) for r in records]
    return PaginatedResponse(
        items=items,
        total=total,
        skip=pagination.skip,
        limit=pagination.limit,
        has_more=(total > 0 and pagination.skip + len(items) < total),
    )


# ---------------------------------------------------------------------------
# GET /api/v1/zones/{zone_name}/analytics
# ---------------------------------------------------------------------------


@router.get("/{zone_name}/analytics", response_model=ZoneAnalyticsResponse)
async def get_zone_analytics(
    zone_name: str,
    period: Literal["hour", "day", "week"] = Query(
        "day",
        description=(
            "Pre-defined time window: 'hour' (last 1 h), 'day' (last 24 h),"
            " or 'week' (last 7 days).  Ignored when both 'since' and 'until'"
            " are provided."
        ),
    ),
    since: datetime | None = Query(
        None,
        description="Start of the analytics window (ISO 8601).  Overrides 'period'.",
    ),
    until: datetime | None = Query(
        None,
        description=(
            "End of the analytics window (ISO 8601).  Defaults to now when omitted."
        ),
    ),
    engine: PipelineEngine = Depends(get_pipeline_engine),
    repo: ZoneEventRepository = Depends(get_zone_event_repo),
) -> ZoneAnalyticsResponse:
    """Return aggregated analytics for *zone_name* over a time window.

    **Computed metrics:**

    * Entry / exit / unique-tag counts
    * Dwell-time statistics: avg, min, max, P50, P90, P99 (from exit + transition events)
    * Hourly entry counts (UTC hour-of-day, 0–23) — useful for traffic heatmaps
    * Peak and average occupancy per 1-hour TimescaleDB bucket

    Dwell percentiles and occupancy statistics use PostgreSQL ordered-set aggregates
    (``percentile_cont``) and TimescaleDB ``time_bucket`` respectively.  These
    require the ``zone_events`` hypertable to be populated by the aggregation stage.
    """
    stage = _get_aggregation_stage(engine)
    if stage.zone_map.get(zone_name) is None:
        raise HTTPException(status_code=404, detail=f"Zone {zone_name!r} not found")

    now = datetime.now(tz=timezone.utc)
    resolved_until = until if until is not None else now

    if since is not None:
        resolved_since = since
    elif period == "hour":
        resolved_since = now - timedelta(hours=1)
    elif period == "week":
        resolved_since = now - timedelta(weeks=1)
    else:  # "day" (default)
        resolved_since = now - timedelta(days=1)

    if resolved_since >= resolved_until:
        raise HTTPException(
            status_code=400,
            detail="'since' must be before 'until'",
        )

    analytics = await repo.get_zone_analytics(zone_name, resolved_since, resolved_until)

    hourly_raw: list[dict] = analytics.pop("entries_by_hour", [])
    entries_by_hour = [HourlyEntryCount(**h) for h in hourly_raw]

    return ZoneAnalyticsResponse(
        zone=zone_name,
        period=period,
        since=resolved_since,
        until=resolved_until,
        entries_by_hour=entries_by_hour,
        **analytics,
    )
