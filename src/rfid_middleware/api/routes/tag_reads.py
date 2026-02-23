"""Tag read history and real-time streaming endpoints."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator
from datetime import datetime, timezone
from typing import TYPE_CHECKING

from fastapi import APIRouter, Depends, Query
from fastapi.responses import StreamingResponse

from rfid_middleware.api.dependencies import (
    PaginationParams,
    SortParams,
    TimeRangeParams,
    get_subscription_manager,
    get_tag_read_repo,
)
from rfid_middleware.api.schemas import PaginatedResponse, TagReadResponse
from rfid_middleware.database.models import TagReadRecord
from rfid_middleware.database.repositories.tag_reads import TagReadRepository

if TYPE_CHECKING:
    from rfid_middleware.api.subscriptions import SubscriptionManager
    from rfid_middleware.pipeline.base import TagReadEvent

router = APIRouter(prefix="/api/v1/reads", tags=["tag-reads"])


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _to_response(record: TagReadRecord) -> TagReadResponse:
    """Convert a TagReadRecord ORM row to a TagReadResponse."""
    return TagReadResponse.model_validate(record)


def _event_to_response(event: TagReadEvent) -> TagReadResponse:
    """Convert a live pipeline TagReadEvent to a TagReadResponse for the SSE stream.

    A new UUID is generated because stream events may not yet be committed to
    the database.  The ``pipeline_timestamp`` is set to now.
    """
    enrichment = event.enrichment
    return TagReadResponse(
        id=uuid.uuid4(),
        epc=event.epc,
        tid=event.tid,
        reader_name=event.reader_name,
        antenna_port=event.antenna_port,
        rssi=event.rssi,
        phase_angle=event.phase_angle,
        frequency=event.frequency,
        read_timestamp=event.timestamp,
        zone=getattr(event, "zone", None),
        sku=enrichment.sku if enrichment else None,
        product_name=enrichment.product_name if enrichment else None,
        category=enrichment.category if enrichment else None,
        enrichment_data=enrichment.model_dump() if enrichment else None,
        pipeline_timestamp=datetime.now(tz=timezone.utc),
    )


# ---------------------------------------------------------------------------
# GET /api/v1/reads
# ---------------------------------------------------------------------------


@router.get("", response_model=PaginatedResponse[TagReadResponse])
async def list_tag_reads(
    epc: str | None = Query(None, description="Filter by exact EPC"),
    zone: str | None = Query(None, description="Filter by zone"),
    reader_name: str | None = Query(None, description="Filter by reader name"),
    antenna_port: int | None = Query(None, description="Filter by antenna port"),
    min_rssi: float | None = Query(None, description="Minimum RSSI threshold (dBm)"),
    max_rssi: float | None = Query(None, description="Maximum RSSI threshold (dBm)"),
    sku: str | None = Query(None, description="Filter by SKU (exact match)"),
    category: str | None = Query(None, description="Filter by category (exact match)"),
    count: bool = Query(
        True,
        description=(
            "Run a COUNT(*) query to populate the 'total' field.  Set to false"
            " to skip the count on large datasets — 'total' will be -1 in that case."
        ),
    ),
    pagination: PaginationParams = Depends(),
    time_range: TimeRangeParams = Depends(),
    sort: SortParams = Depends(),
    repo: TagReadRepository = Depends(get_tag_read_repo),
) -> PaginatedResponse[TagReadResponse]:
    """Query historical tag reads with flexible filtering and pagination.

    Filters are ANDed together; omitting a filter parameter returns all records
    for that dimension.  Use ``since``/``until`` (from the time-range params)
    to bound the query to a specific time window — this is strongly recommended
    for large datasets as TimescaleDB can chunk-prune the query.

    **Performance note:** the default ``count=true`` runs a ``COUNT(*)`` query
    after the data query.  On very large hypertables this can be slow.  Pass
    ``count=false`` to skip the count and receive ``total: -1`` in the
    response — useful for infinite-scroll UIs that don't need an exact total.
    """
    records, total = await repo.query_filtered(
        epc=epc,
        zone=zone,
        reader_name=reader_name,
        antenna_port=antenna_port,
        min_rssi=min_rssi,
        max_rssi=max_rssi,
        sku=sku,
        category=category,
        since=time_range.since,
        until=time_range.until,
        sort_by=sort.sort_by,
        sort_order=sort.sort_order,
        skip=pagination.skip,
        limit=pagination.limit,
        include_count=count,
    )
    items = [_to_response(r) for r in records]
    return PaginatedResponse(
        items=items,
        total=total,
        skip=pagination.skip,
        limit=pagination.limit,
        has_more=(total == -1 and len(items) == pagination.limit)
        or (total > 0 and pagination.skip + len(items) < total),
    )


# ---------------------------------------------------------------------------
# GET /api/v1/reads/latest
# ---------------------------------------------------------------------------


@router.get("/latest", response_model=PaginatedResponse[TagReadResponse])
async def latest_per_epc(
    zone: str | None = Query(None, description="Filter to a specific zone"),
    since: datetime | None = Query(
        None,
        description=(
            "Lower bound on read_timestamp.  Defaults to one hour ago."
            "  Use a wider window if your tags read less frequently."
        ),
    ),
    count: bool = Query(
        True,
        description="Run COUNT(DISTINCT epc) for the total field.  Pass false to skip.",
    ),
    pagination: PaginationParams = Depends(),
    repo: TagReadRepository = Depends(get_tag_read_repo),
) -> PaginatedResponse[TagReadResponse]:
    """Return the most recent read for each unique EPC (current inventory snapshot).

    Uses a PostgreSQL ``DISTINCT ON (epc)`` query which is far more efficient
    than a ``GROUP BY`` + subquery on a TimescaleDB hypertable.  This is the
    primary endpoint for answering "which tags are currently visible?".

    Results are ordered by EPC (ascending) because ``DISTINCT ON`` requires the
    distinct column to lead the ``ORDER BY`` clause.  Pagination (skip/limit)
    operates on this ordered result.

    *since* defaults to one hour ago.  Widen the window if tags are read less
    frequently than once per hour.
    """
    records, total = await repo.query_latest_per_epc(
        zone=zone,
        since=since,
        skip=pagination.skip,
        limit=pagination.limit,
        include_count=count,
    )
    items = [_to_response(r) for r in records]
    return PaginatedResponse(
        items=items,
        total=total,
        skip=pagination.skip,
        limit=pagination.limit,
        has_more=(total == -1 and len(items) == pagination.limit)
        or (total > 0 and pagination.skip + len(items) < total),
    )


# ---------------------------------------------------------------------------
# GET /api/v1/reads/stream  (Server-Sent Events)
# ---------------------------------------------------------------------------


async def _sse_generator(
    queue: asyncio.Queue,
    sub_id: str,
    manager: SubscriptionManager,
) -> AsyncIterator[bytes]:
    """Async generator that yields SSE-formatted bytes from the subscription queue.

    Each tag-read event is emitted as::

        event: tag_read
        data: {json}\\n\\n

    A comment heartbeat is sent every 15 seconds when no events arrive, which
    keeps the HTTP connection alive through proxies and load-balancers::

        : heartbeat\\n\\n
    """
    try:
        while True:
            try:
                event: TagReadEvent = await asyncio.wait_for(queue.get(), timeout=15.0)
                response = _event_to_response(event)
                data = response.model_dump_json()
                yield f"event: tag_read\ndata: {data}\n\n".encode()
            except asyncio.TimeoutError:
                # Heartbeat — SSE comment keeps the connection alive
                yield b": heartbeat\n\n"
    except asyncio.CancelledError:
        pass
    finally:
        manager.unsubscribe(sub_id)


@router.get(
    "/stream",
    summary="Real-time tag read stream (SSE)",
    response_class=StreamingResponse,
)
async def stream_tag_reads(
    epc: str | None = Query(None, description="Filter stream to a single EPC"),
    zone: str | None = Query(None, description="Filter stream to a specific zone"),
    manager: SubscriptionManager = Depends(get_subscription_manager),
) -> StreamingResponse:
    """Stream tag read events in real time using Server-Sent Events (SSE).

    Connect with ``EventSource`` or ``curl -N``.  The server pushes one
    ``tag_read`` event per processed tag read, JSON-encoded as a
    ``TagReadResponse``.  A ``: heartbeat`` comment is sent every 15 seconds
    to keep the connection alive through proxies.

    Optional filters narrow the stream to a single EPC or zone.  Unmatched
    events are dropped server-side; clients never see them.

    Events that arrive faster than the client can consume are dropped (not
    buffered beyond 1 000 events per subscriber) to prevent the stream from
    causing back-pressure on the pipeline.

    Disconnect by closing the HTTP connection; the subscription is cleaned up
    automatically.
    """
    sub_id, queue = manager.subscribe(filter_epc=epc, filter_zone=zone)
    return StreamingResponse(
        _sse_generator(queue, sub_id, manager),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",  # disable nginx buffering
        },
    )
