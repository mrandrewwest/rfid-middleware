"""Webhook management REST API — CRUD, test, and delivery stats endpoints."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import structlog
from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import Response

from rfid_middleware.api.dependencies import get_webhook_manager
from rfid_middleware.api.webhooks.models import WebhookConfig, WebhookUpdate

router = APIRouter(prefix="/api/v1/webhooks", tags=["webhooks"])

_log = structlog.get_logger(__name__)


# ---------------------------------------------------------------------------
# Helper
# ---------------------------------------------------------------------------


def _get_mgr(request: Request) -> Any:
    """Return the WebhookManager from app.state (via the shared dependency)."""
    return get_webhook_manager(request)


# ---------------------------------------------------------------------------
# Endpoints — static paths BEFORE /{webhook_id}
# ---------------------------------------------------------------------------


@router.post("", status_code=201)
async def register_webhook(config: WebhookConfig, request: Request) -> WebhookConfig:
    """Register a new webhook endpoint.

    The ``id`` field in the request body is ignored — a fresh UUID is always
    generated server-side to prevent ID collision.
    """
    mgr = _get_mgr(request)
    # Always generate a fresh ID on registration.
    new_config = WebhookConfig(
        name=config.name,
        url=config.url,
        events=config.events,
        filters=config.filters,
        enabled=config.enabled,
        secret=config.secret,
        retry_attempts=config.retry_attempts,
        timeout_seconds=config.timeout_seconds,
    )
    return mgr.register(new_config)


@router.get("")
async def list_webhooks(request: Request) -> list[WebhookConfig]:
    """List all registered webhooks."""
    return _get_mgr(request).list_webhooks()


@router.get("/{webhook_id}")
async def get_webhook(webhook_id: str, request: Request) -> WebhookConfig:
    """Return a single webhook by ID.  404 if not found."""
    webhook = _get_mgr(request).get_webhook(webhook_id)
    if webhook is None:
        raise HTTPException(status_code=404, detail="Webhook not found")
    return webhook


@router.patch("/{webhook_id}")
async def update_webhook(
    webhook_id: str,
    updates: WebhookUpdate,
    request: Request,
) -> WebhookConfig:
    """Partially update a webhook.  Only fields present in the request body are changed."""
    updated = _get_mgr(request).update_webhook(webhook_id, updates)
    if updated is None:
        raise HTTPException(status_code=404, detail="Webhook not found")
    return updated


@router.delete("/{webhook_id}", status_code=204, response_class=Response)
async def delete_webhook(webhook_id: str, request: Request) -> Response:
    """Delete a webhook.  204 on success, 404 if not found."""
    found = _get_mgr(request).unregister(webhook_id)
    if not found:
        raise HTTPException(status_code=404, detail="Webhook not found")
    return Response(status_code=204)


@router.post("/{webhook_id}/test")
async def test_webhook(webhook_id: str, request: Request) -> dict[str, Any]:
    """Send a synthetic ``zone_entry`` event to the webhook and return the delivery result.

    Useful for verifying connectivity and HMAC signature handling without
    waiting for a real pipeline event.

    Returns::

        {
          "success": bool,
          "status_code": int | null,
          "response_time_ms": float,
          "error": str | null
        }
    """
    mgr = _get_mgr(request)
    webhook = mgr.get_webhook(webhook_id)
    if webhook is None:
        raise HTTPException(status_code=404, detail="Webhook not found")

    now = datetime.now(timezone.utc).isoformat()
    test_payload: dict[str, Any] = {
        "event_type": "zone_entry",
        "timestamp": now,
        "data": {
            "event_type": "zone_entry",
            "epc": "E2801170000002151900TEST",
            "zone": "test-zone",
            "from_zone": None,
            "to_zone": "test-zone",
            "dwell_seconds": None,
            "read_count": None,
            "rssi": -55.0,
            "reader_name": "test-reader",
            "antenna_port": 1,
            "enrichment_data": None,
            "timestamp": now,
        },
    }
    return await mgr.deliver_direct(webhook, "zone_entry", test_payload)


@router.get("/{webhook_id}/stats")
async def get_webhook_stats(webhook_id: str, request: Request) -> dict[str, Any]:
    """Return delivery statistics for a single webhook.

    Returns::

        {
          "total_deliveries": int,
          "successful": int,
          "failed": int,
          "avg_response_ms": float,
          "last_delivery": "<ISO-8601>" | null,
          "last_error": str | null
        }
    """
    mgr = _get_mgr(request)
    if mgr.get_webhook(webhook_id) is None:
        raise HTTPException(status_code=404, detail="Webhook not found")
    stats = mgr.get_stats(webhook_id)
    if stats is None:
        return {
            "total_deliveries": 0,
            "successful": 0,
            "failed": 0,
            "avg_response_ms": 0.0,
            "last_delivery": None,
            "last_error": None,
        }
    return {
        "total_deliveries": stats.total_deliveries,
        "successful": stats.successful,
        "failed": stats.failed,
        "avg_response_ms": round(stats.avg_response_ms, 2),
        "last_delivery": (
            stats.last_delivery.isoformat() if stats.last_delivery else None
        ),
        "last_error": stats.last_error,
    }
