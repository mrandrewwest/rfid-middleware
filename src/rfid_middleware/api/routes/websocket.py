"""WebSocket endpoint for real-time event streaming."""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

import structlog
from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from rfid_middleware.pipeline.base import TagReadEvent

if TYPE_CHECKING:
    from rfid_middleware.api.subscriptions import SubscriptionManager

router = APIRouter(tags=["websocket"])

_log = structlog.get_logger(__name__)

# Valid event type tokens for the ``event_types`` query parameter.
_VALID_EVENT_TYPES: frozenset[str] = frozenset(
    {"read", "zone_entry", "zone_exit", "zone_transition"}
)


def _tag_read_to_dict(event: TagReadEvent) -> dict[str, Any]:
    """Convert a pipeline *TagReadEvent* to a JSON-serialisable dict.

    Mirrors the field set of ``TagReadResponse`` but without hitting the ORM
    (live events have not been committed to the database yet).
    """
    enrichment = getattr(event, "enrichment", None)
    ts = event.timestamp
    return {
        "id": str(uuid.uuid4()),
        "epc": event.epc,
        "tid": event.tid,
        "reader_name": event.reader_name,
        "antenna_port": event.antenna_port,
        "rssi": event.rssi,
        "phase_angle": event.phase_angle,
        "frequency": event.frequency,
        "read_timestamp": ts.isoformat() if isinstance(ts, datetime) else str(ts),
        "zone": getattr(event, "zone", None),
        "sku": enrichment.sku if enrichment else None,
        "product_name": enrichment.product_name if enrichment else None,
        "category": enrichment.category if enrichment else None,
        "enrichment_data": enrichment.model_dump() if enrichment else None,
        "pipeline_timestamp": datetime.now(timezone.utc).isoformat(),
    }


def _zone_dict_to_serialisable(event_dict: dict[str, Any]) -> dict[str, Any]:
    """Replace any *datetime* values in *event_dict* with ISO-format strings."""
    return {
        k: v.isoformat() if isinstance(v, datetime) else v
        for k, v in event_dict.items()
    }


@router.websocket("/api/v1/ws/events")
async def websocket_events(websocket: WebSocket) -> None:
    """Real-time event stream over WebSocket.

    **Query parameters**

    - ``epc`` — filter to a single EPC (exact match, optional).
    - ``zone`` — filter to a single zone name (optional).
    - ``event_types`` — comma-separated list of event types to receive.
      Valid values: ``read``, ``zone_entry``, ``zone_exit``,
      ``zone_transition``.  Omit or leave empty to receive all event types.

    **Message formats**

    Every message is a JSON object with a ``type`` discriminator field::

        {"type": "tag_read",        "data": { ... TagReadResponse fields ... }}
        {"type": "zone_entry",      "data": { ... ZoneEventResponse fields ... }}
        {"type": "zone_exit",       "data": { ... ZoneEventResponse fields ... }}
        {"type": "zone_transition", "data": { ... ZoneEventResponse fields ... }}
        {"type": "heartbeat",       "timestamp": "<ISO-8601>"}

    A heartbeat is sent every 15 seconds when no events have been delivered
    to keep the connection alive and allow the client to detect stale sockets.

    **Error handling**

    If the subscription manager is unavailable at connection time the socket
    is immediately closed with code 1011 (Internal Error).  Any error that
    occurs while sending (e.g. client disconnected mid-write) causes the
    handler to exit cleanly; the subscription is always removed in the
    ``finally`` block to prevent memory leaks.
    """
    sub_manager: SubscriptionManager | None = getattr(
        websocket.app.state, "subscription_manager", None
    )
    if sub_manager is None:
        await websocket.close(code=1011, reason="Service unavailable")
        return

    # Parse query parameters from the WebSocket URL.
    filter_epc: str | None = websocket.query_params.get("epc") or None
    filter_zone: str | None = websocket.query_params.get("zone") or None
    event_types_param: str | None = websocket.query_params.get("event_types")

    event_types: list[str] | None = None
    if event_types_param:
        parsed = [
            t.strip()
            for t in event_types_param.split(",")
            if t.strip() in _VALID_EVENT_TYPES
        ]
        event_types = parsed if parsed else None  # None = accept all

    await websocket.accept()
    sub_id, queue = sub_manager.subscribe_ws(
        filter_epc=filter_epc,
        filter_zone=filter_zone,
        event_types=event_types,
    )
    _log.info(
        "websocket_connected",
        sub_id=sub_id,
        filter_epc=filter_epc,
        filter_zone=filter_zone,
        event_types=event_types,
    )

    try:
        while True:
            # Block for up to 15 s waiting for an event; send a heartbeat on timeout.
            try:
                item = await asyncio.wait_for(queue.get(), timeout=15.0)
            except asyncio.TimeoutError:
                heartbeat: dict[str, Any] = {
                    "type": "heartbeat",
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                }
                await websocket.send_text(json.dumps(heartbeat))
                continue

            # Build the typed message envelope.
            if isinstance(item, TagReadEvent):
                msg: dict[str, Any] = {
                    "type": "tag_read",
                    "data": _tag_read_to_dict(item),
                }
            else:
                # Zone event: item is tuple[str, dict] placed by publish_zone_event().
                event_type, event_dict = item
                msg = {
                    "type": event_type,
                    "data": _zone_dict_to_serialisable(event_dict),
                }

            await websocket.send_text(json.dumps(msg, default=str))

    except WebSocketDisconnect:
        pass
    except Exception as exc:
        _log.warning("websocket_send_error", sub_id=sub_id, error=str(exc))
    finally:
        sub_manager.unsubscribe_ws(sub_id)
        _log.info("websocket_disconnected", sub_id=sub_id)
