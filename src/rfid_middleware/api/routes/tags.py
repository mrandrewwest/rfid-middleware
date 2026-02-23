"""Live tag tracking, read history, and search endpoints."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import TYPE_CHECKING

from fastapi import APIRouter, Depends, HTTPException, Query

from rfid_middleware.api.dependencies import (
    PaginationParams,
    TimeRangeParams,
    get_item_master_repo,
    get_pipeline_engine,
    get_tag_read_repo,
    get_zone_event_repo,
)
from rfid_middleware.api.schemas import (
    PaginatedResponse,
    TagPresenceResponse,
    TagReadResponse,
    TagTrackResponse,
    ZoneEventResponse,
)
from rfid_middleware.database.models import TagReadRecord, ZoneEventRecord
from rfid_middleware.database.repositories.item_master import ItemMasterRepository
from rfid_middleware.database.repositories.tag_reads import TagReadRepository
from rfid_middleware.database.repositories.zone_events import ZoneEventRepository
from rfid_middleware.pipeline.engine import PipelineEngine

if TYPE_CHECKING:
    from rfid_middleware.pipeline.base import EnrichmentData
    from rfid_middleware.pipeline.stages.aggregation.stage import AggregationStage
    from rfid_middleware.pipeline.stages.aggregation.state import TagPresence
    from rfid_middleware.pipeline.stages.enrichment import EnrichmentStage

router = APIRouter(prefix="/api/v1/tags", tags=["tags"])


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _get_aggregation_stage(engine: PipelineEngine) -> AggregationStage:
    from rfid_middleware.pipeline.stages.aggregation.stage import AggregationStage

    stage: AggregationStage | None = engine.get_stage(AggregationStage)
    if stage is None:
        raise HTTPException(
            status_code=503,
            detail="Aggregation stage not initialized",
        )
    return stage


def _get_enrichment_cache(engine: PipelineEngine) -> dict[str, EnrichmentData]:
    """Return the enrichment stage's live EPC→EnrichmentData cache, or empty dict."""
    from rfid_middleware.pipeline.stages.enrichment import EnrichmentStage

    stage: EnrichmentStage | None = engine.get_stage(EnrichmentStage)
    return stage._cache if stage is not None else {}


def _to_tag_read_response(record: TagReadRecord) -> TagReadResponse:
    return TagReadResponse.model_validate(record)


def _to_zone_event_response(record: ZoneEventRecord) -> ZoneEventResponse:
    return ZoneEventResponse.model_validate(record)


def _presence_to_response(p: TagPresence) -> TagPresenceResponse:
    return TagPresenceResponse(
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


def _build_track_response(
    epc: str,
    presence: TagPresence | None,
    enrichment: EnrichmentData | None,
    recent_reads: list[TagReadRecord],
    zone_history: list[ZoneEventRecord],
) -> TagTrackResponse:
    """Assemble a TagTrackResponse from the various data sources."""
    current_zone: str | None = presence.zone if presence is not None else None
    current_dwell: float | None = presence.dwell_seconds if presence is not None else None

    return TagTrackResponse(
        epc=epc,
        current_zone=current_zone,
        current_dwell_seconds=current_dwell,
        enrichment=enrichment,
        recent_reads=[_to_tag_read_response(r) for r in recent_reads],
        zone_history=[_to_zone_event_response(r) for r in zone_history],
    )


# ---------------------------------------------------------------------------
# GET /api/v1/tags   (IMPORTANT: declared before /{epc} so it isn't shadowed)
# ---------------------------------------------------------------------------


@router.get("", response_model=PaginatedResponse[TagPresenceResponse])
async def list_tags(
    zone: str | None = Query(None, description="Filter to tags currently in this zone"),
    epc_prefix: str | None = Query(
        None,
        description="Return only tags whose EPC starts with this prefix (case-insensitive)",
    ),
    pagination: PaginationParams = Depends(),
    engine: PipelineEngine = Depends(get_pipeline_engine),
) -> PaginatedResponse[TagPresenceResponse]:
    """Return all tags currently tracked in memory by the aggregation stage.

    This is a live, in-memory snapshot — no database queries are executed.
    Tags that have timed out (not seen within ``tag_timeout_seconds``) are
    automatically evicted from the state store and will not appear here.

    Use ``zone`` to filter to a single zone, or ``epc_prefix`` to narrow to a
    group of tags (e.g., a product-type prefix).
    """
    stage = _get_aggregation_stage(engine)

    all_tags = stage.tag_state_store.search(epc_prefix=epc_prefix, zone=zone)

    # Sort by EPC for deterministic ordering, then paginate in-memory.
    all_tags.sort(key=lambda t: t.epc)
    total = len(all_tags)
    page = all_tags[pagination.skip : pagination.skip + pagination.limit]

    return PaginatedResponse(
        items=[_presence_to_response(p) for p in page],
        total=total,
        skip=pagination.skip,
        limit=pagination.limit,
        has_more=pagination.skip + len(page) < total,
    )


# ---------------------------------------------------------------------------
# GET /api/v1/tags/search  (declared before /{epc} to prevent shadowing)
# ---------------------------------------------------------------------------


@router.get("/search", response_model=PaginatedResponse[TagTrackResponse])
async def search_tags(
    q: str = Query(
        ...,
        min_length=1,
        description=(
            "Search term.  Matches against EPC (prefix), SKU (contains),"
            " and product_name (contains).  Case-insensitive."
        ),
    ),
    pagination: PaginationParams = Depends(),
    engine: PipelineEngine = Depends(get_pipeline_engine),
    item_repo: ItemMasterRepository = Depends(get_item_master_repo),
) -> PaginatedResponse[TagTrackResponse]:
    """Search for tags by EPC prefix, SKU, or product name.

    Searches the item master database for enrichment context and cross-references
    the live tag state store for current zone information.  Returns a lightweight
    ``TagTrackResponse`` with empty ``recent_reads`` and ``zone_history`` for
    performance (callers can fetch full detail via ``GET /api/v1/tags/{epc}``).

    Results are deduplicated by EPC (a tag may match both the item master and the
    live state store).
    """
    stage = _get_aggregation_stage(engine)
    enrichment_cache = _get_enrichment_cache(engine)

    # 1. Search item master (DB) — returns EPCs matching SKU / product_name / EPC prefix.
    matched_items = await item_repo.list_filtered(
        skip=0,
        limit=500,  # generous cap for search; real pagination applied below
        search=q,
    )
    db_epcs: set[str] = {item.epc for item in matched_items}

    # 2. Search live state store — tags whose EPC starts with the query string.
    live_tags = stage.tag_state_store.search(epc_prefix=q.upper())
    live_epcs: set[str] = {p.epc for p in live_tags}

    # 3. Combine and deduplicate; sort for deterministic ordering.
    all_epcs: list[str] = sorted(db_epcs | live_epcs)
    total = len(all_epcs)
    page_epcs = all_epcs[pagination.skip : pagination.skip + pagination.limit]

    # 4. Build lightweight TagTrackResponse for each EPC in the page.
    results: list[TagTrackResponse] = []
    for epc in page_epcs:
        presence = stage.tag_state_store.get(epc)
        enrichment = enrichment_cache.get(epc)
        results.append(
            _build_track_response(
                epc=epc,
                presence=presence,
                enrichment=enrichment,
                recent_reads=[],   # lightweight — omit read history
                zone_history=[],   # lightweight — omit zone history
            )
        )

    return PaginatedResponse(
        items=results,
        total=total,
        skip=pagination.skip,
        limit=pagination.limit,
        has_more=pagination.skip + len(results) < total,
    )


# ---------------------------------------------------------------------------
# GET /api/v1/tags/{epc}
# ---------------------------------------------------------------------------


@router.get("/{epc}", response_model=TagTrackResponse)
async def get_tag(
    epc: str,
    engine: PipelineEngine = Depends(get_pipeline_engine),
    read_repo: TagReadRepository = Depends(get_tag_read_repo),
    zone_event_repo: ZoneEventRepository = Depends(get_zone_event_repo),
) -> TagTrackResponse:
    """Return full tracking detail for a single EPC.

    Combines three data sources:

    * **Live state** — current zone and dwell time from the in-memory ``TagStateStore``.
    * **Recent reads** — the 20 most recent ``tag_read_records`` rows from TimescaleDB.
    * **Zone history** — the 50 most recent zone events from the ``zone_events`` hypertable.
    * **Enrichment** — item master metadata from the enrichment stage cache (no DB query).

    Returns HTTP 404 when the tag is not in the live state store *and* has no
    database records (i.e., it has never been seen by this middleware instance).
    """
    epc_upper = epc.upper()
    stage = _get_aggregation_stage(engine)
    enrichment_cache = _get_enrichment_cache(engine)

    presence = stage.tag_state_store.get(epc_upper)
    enrichment = enrichment_cache.get(epc_upper)

    # Fetch read history and zone history concurrently.
    reads_coro = read_repo.query_by_epc(epc_upper, limit=20)
    events_coro = zone_event_repo.get_events_by_epc(epc_upper, limit=50)

    (recent_reads_raw, _total_reads), (zone_history_raw, _total_events) = (
        await asyncio.gather(
            _wrap_epc_reads(reads_coro),
            _wrap_epc_events(events_coro),
        )
    )

    if presence is None and not recent_reads_raw and not zone_history_raw:
        raise HTTPException(status_code=404, detail=f"Tag {epc_upper!r} not found")

    return _build_track_response(
        epc=epc_upper,
        presence=presence,
        enrichment=enrichment,
        recent_reads=recent_reads_raw,
        zone_history=zone_history_raw,
    )


# ---------------------------------------------------------------------------
# GET /api/v1/tags/{epc}/reads
# ---------------------------------------------------------------------------


@router.get("/{epc}/reads", response_model=PaginatedResponse[TagReadResponse])
async def list_tag_reads(
    epc: str,
    pagination: PaginationParams = Depends(),
    time_range: TimeRangeParams = Depends(),
    read_repo: TagReadRepository = Depends(get_tag_read_repo),
) -> PaginatedResponse[TagReadResponse]:
    """Return the read history for a single EPC, newest first.

    Queries the ``tag_read_records`` TimescaleDB hypertable.  Use ``since`` /
    ``until`` to bound the scan to a specific window — strongly recommended for
    tags with high read rates.
    """
    epc_upper = epc.upper()
    records, total = await read_repo.query_filtered(
        epc=epc_upper,
        since=time_range.since,
        until=time_range.until,
        skip=pagination.skip,
        limit=pagination.limit,
        include_count=True,
    )
    items = [_to_tag_read_response(r) for r in records]
    return PaginatedResponse(
        items=items,
        total=total,
        skip=pagination.skip,
        limit=pagination.limit,
        has_more=(total > 0 and pagination.skip + len(items) < total),
    )


# ---------------------------------------------------------------------------
# GET /api/v1/tags/{epc}/events
# ---------------------------------------------------------------------------


@router.get("/{epc}/events", response_model=PaginatedResponse[ZoneEventResponse])
async def list_tag_zone_events(
    epc: str,
    pagination: PaginationParams = Depends(),
    time_range: TimeRangeParams = Depends(),
    zone_event_repo: ZoneEventRepository = Depends(get_zone_event_repo),
) -> PaginatedResponse[ZoneEventResponse]:
    """Return the zone event history for a single EPC, newest first.

    Queries the ``zone_events`` TimescaleDB hypertable.  Results include all
    event types (entry, exit, transition) for the given tag.
    """
    epc_upper = epc.upper()
    records, total = await zone_event_repo.get_events_by_epc(
        epc=epc_upper,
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
# Private async wrappers (allow asyncio.gather on coros with different shapes)
# ---------------------------------------------------------------------------


async def _wrap_epc_reads(
    coro,
) -> tuple[list[TagReadRecord], int]:
    """Wrap query_by_epc (returns list) into the (list, total) tuple shape."""
    records: list[TagReadRecord] = await coro
    return records, len(records)


async def _wrap_epc_events(
    coro,
) -> tuple[list[ZoneEventRecord], int]:
    """Wrap get_events_by_epc (returns (list, total)) — already the right shape."""
    return await coro
