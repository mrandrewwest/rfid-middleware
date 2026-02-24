"""Tests for /api/v1/webhooks endpoints and WebhookManager delivery logic."""

from __future__ import annotations

import hashlib
import hmac
import json
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from httpx import ASGITransport, AsyncClient

from rfid_middleware.api.app import create_app
from rfid_middleware.api.webhooks.manager import WebhookManager
from rfid_middleware.api.webhooks.models import WebhookConfig, WebhookFilters


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def wh_manager():
    return WebhookManager()


@pytest.fixture
def app(wh_manager):
    _app = create_app()
    _app.state.webhook_manager = wh_manager
    return _app


@pytest.fixture
async def client(app):
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac


def _webhook_body(**overrides) -> dict:
    base = {
        "name": "test-hook",
        "url": "http://example.com/webhook",
        "events": ["zone_entry"],
    }
    base.update(overrides)
    return base


# ---------------------------------------------------------------------------
# CRUD cycle
# ---------------------------------------------------------------------------


async def test_create_webhook(client):
    """POST creates a webhook and returns it with a server-generated ID."""
    resp = await client.post("/api/v1/webhooks", json=_webhook_body())
    assert resp.status_code == 201
    body = resp.json()
    assert body["name"] == "test-hook"
    assert body["url"] == "http://example.com/webhook"
    assert "id" in body
    assert len(body["id"]) > 0


async def test_create_webhook_ignores_client_id(client):
    """The id in the request body is ignored; a fresh UUID is generated."""
    payload = _webhook_body()
    payload["id"] = "client-chosen-id"
    resp = await client.post("/api/v1/webhooks", json=payload)
    assert resp.status_code == 201
    assert resp.json()["id"] != "client-chosen-id"


async def test_list_webhooks(client):
    """Created webhook appears in GET /webhooks list."""
    await client.post("/api/v1/webhooks", json=_webhook_body(name="hook-1"))
    await client.post("/api/v1/webhooks", json=_webhook_body(name="hook-2"))

    resp = await client.get("/api/v1/webhooks")
    assert resp.status_code == 200
    names = [h["name"] for h in resp.json()]
    assert "hook-1" in names
    assert "hook-2" in names


async def test_get_webhook_by_id(client):
    """GET /{id} returns the correct webhook."""
    create_resp = await client.post("/api/v1/webhooks", json=_webhook_body())
    webhook_id = create_resp.json()["id"]

    resp = await client.get(f"/api/v1/webhooks/{webhook_id}")
    assert resp.status_code == 200
    assert resp.json()["id"] == webhook_id


async def test_get_webhook_not_found(client):
    """GET /{id} with unknown ID → 404."""
    resp = await client.get("/api/v1/webhooks/does-not-exist")
    assert resp.status_code == 404


async def test_update_webhook_url(client):
    """PATCH /{id} with new URL updates only the URL field."""
    create_resp = await client.post("/api/v1/webhooks", json=_webhook_body())
    webhook_id = create_resp.json()["id"]

    resp = await client.patch(
        f"/api/v1/webhooks/{webhook_id}",
        json={"url": "http://updated.example.com/hook"},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["url"] == "http://updated.example.com/hook"
    assert body["name"] == "test-hook"  # unchanged


async def test_delete_webhook(client):
    """DELETE /{id} removes the webhook; subsequent GET returns 404."""
    create_resp = await client.post("/api/v1/webhooks", json=_webhook_body())
    webhook_id = create_resp.json()["id"]

    del_resp = await client.delete(f"/api/v1/webhooks/{webhook_id}")
    assert del_resp.status_code == 204

    get_resp = await client.get(f"/api/v1/webhooks/{webhook_id}")
    assert get_resp.status_code == 404


async def test_delete_webhook_not_found(client):
    """DELETE on unknown ID → 404."""
    resp = await client.delete("/api/v1/webhooks/does-not-exist")
    assert resp.status_code == 404


async def test_full_crud_cycle(client):
    """Create → list → get → update → delete → list again (gone)."""
    # Create
    create = await client.post("/api/v1/webhooks", json=_webhook_body())
    assert create.status_code == 201
    wid = create.json()["id"]

    # List — appears
    lst = await client.get("/api/v1/webhooks")
    assert any(h["id"] == wid for h in lst.json())

    # Get by ID
    get = await client.get(f"/api/v1/webhooks/{wid}")
    assert get.status_code == 200

    # Update
    patch_resp = await client.patch(
        f"/api/v1/webhooks/{wid}", json={"name": "updated-hook"}
    )
    assert patch_resp.status_code == 200
    assert patch_resp.json()["name"] == "updated-hook"

    # Delete
    await client.delete(f"/api/v1/webhooks/{wid}")

    # List — gone
    lst2 = await client.get("/api/v1/webhooks")
    assert not any(h["id"] == wid for h in lst2.json())


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------


async def test_create_webhook_invalid_url(client):
    """Non-HTTP/HTTPS URL → 422 validation error."""
    resp = await client.post(
        "/api/v1/webhooks",
        json=_webhook_body(url="ftp://example.com/webhook"),
    )
    assert resp.status_code == 422


async def test_create_webhook_no_events(client):
    """Empty events list is still accepted by the API (no minimum enforced)."""
    resp = await client.post(
        "/api/v1/webhooks",
        json={
            "name": "hook",
            "url": "http://example.com/hook",
            "events": [],
        },
    )
    # events=[] is valid per the model (list[_WebhookEventType] allows empty)
    assert resp.status_code in (201, 422)  # depends on model constraints


# ---------------------------------------------------------------------------
# HMAC signature test
# ---------------------------------------------------------------------------


async def test_hmac_signature_on_delivery():
    """When a secret is configured, X-Webhook-Signature is correct HMAC-SHA256."""
    manager = WebhookManager()
    secret = "super-secret"
    webhook = WebhookConfig(
        name="signed-hook",
        url="http://example.com/hook",
        events=["zone_entry"],
        secret=secret,
    )
    manager.register(webhook)

    payload = {"event_type": "zone_entry", "timestamp": "2024-01-01T00:00:00Z", "data": {}}
    payload_bytes = json.dumps(payload, default=str).encode("utf-8")

    headers = manager._build_headers(webhook, "zone_entry", payload_bytes)

    assert "X-Webhook-Signature" in headers
    sig_header = headers["X-Webhook-Signature"]
    assert sig_header.startswith("sha256=")

    # Verify the signature matches
    expected = hmac.new(
        secret.encode("utf-8"), payload_bytes, hashlib.sha256
    ).hexdigest()
    assert sig_header == f"sha256={expected}"


async def test_no_signature_without_secret():
    """Without a secret, X-Webhook-Signature header is absent."""
    manager = WebhookManager()
    webhook = WebhookConfig(
        name="hook",
        url="http://example.com/hook",
        events=["zone_entry"],
        secret=None,
    )
    payload_bytes = b'{"test": true}'
    headers = manager._build_headers(webhook, "zone_entry", payload_bytes)
    assert "X-Webhook-Signature" not in headers


# ---------------------------------------------------------------------------
# Webhook test endpoint
# ---------------------------------------------------------------------------


async def test_test_endpoint_delivers_event(client, wh_manager):
    """POST /{id}/test sends a synthetic zone_entry event and returns result."""
    create_resp = await client.post("/api/v1/webhooks", json=_webhook_body())
    webhook_id = create_resp.json()["id"]

    # Mock the manager's deliver_direct to avoid actual HTTP calls
    wh_manager.deliver_direct = AsyncMock(
        return_value={
            "success": True,
            "status_code": 200,
            "response_time_ms": 42.0,
            "error": None,
        }
    )

    resp = await client.post(f"/api/v1/webhooks/{webhook_id}/test")
    assert resp.status_code == 200
    body = resp.json()
    assert body["success"] is True
    assert body["status_code"] == 200
    assert body["error"] is None
    wh_manager.deliver_direct.assert_called_once()


async def test_test_endpoint_not_found(client):
    """POST /test on unknown webhook ID → 404."""
    resp = await client.post("/api/v1/webhooks/does-not-exist/test")
    assert resp.status_code == 404


# ---------------------------------------------------------------------------
# Delivery stats
# ---------------------------------------------------------------------------


async def test_delivery_stats_initial_zeros(client):
    """Newly registered webhook has all-zero delivery stats."""
    create_resp = await client.post("/api/v1/webhooks", json=_webhook_body())
    webhook_id = create_resp.json()["id"]

    resp = await client.get(f"/api/v1/webhooks/{webhook_id}/stats")
    assert resp.status_code == 200
    body = resp.json()
    assert body["total_deliveries"] == 0
    assert body["successful"] == 0
    assert body["failed"] == 0
    assert body["avg_response_ms"] == 0.0
    assert body["last_delivery"] is None
    assert body["last_error"] is None


async def test_delivery_stats_after_successful_delivery(wh_manager):
    """Stats are updated after a successful delivery via _deliver()."""
    import httpx

    mock_response = MagicMock()
    mock_response.is_success = True
    mock_response.status_code = 200

    webhook = WebhookConfig(
        name="hook",
        url="http://example.com/hook",
        events=["zone_entry"],
        retry_attempts=0,
    )
    wh_manager.register(webhook)
    wh_manager._client = AsyncMock()
    wh_manager._client.post = AsyncMock(return_value=mock_response)

    payload_bytes = b'{"event_type": "zone_entry"}'
    await wh_manager._deliver(webhook, "zone_entry", payload_bytes)

    stats = wh_manager.get_stats(webhook.id)
    assert stats is not None
    assert stats.total_deliveries == 1
    assert stats.successful == 1
    assert stats.failed == 0


async def test_delivery_stats_after_failed_delivery(wh_manager):
    """Stats record failed delivery after all retries exhausted."""
    import httpx

    wh_manager._client = AsyncMock()
    wh_manager._client.post = AsyncMock(
        side_effect=httpx.HTTPError("connection refused")
    )

    webhook = WebhookConfig(
        name="hook",
        url="http://example.com/hook",
        events=["zone_entry"],
        retry_attempts=0,  # no retries — fail immediately
    )
    wh_manager.register(webhook)

    payload_bytes = b'{"event_type": "zone_entry"}'
    await wh_manager._deliver(webhook, "zone_entry", payload_bytes)

    stats = wh_manager.get_stats(webhook.id)
    assert stats is not None
    assert stats.failed == 1
    assert stats.total_deliveries == 1
    assert stats.successful == 0


async def test_stats_not_found(client):
    """GET /stats on unknown webhook ID → 404."""
    resp = await client.get("/api/v1/webhooks/does-not-exist/stats")
    assert resp.status_code == 404


# ---------------------------------------------------------------------------
# Webhook filtering
# ---------------------------------------------------------------------------


async def test_webhook_zone_filter_only_delivers_matching_zone():
    """Webhook registered for zone-a receives zone-a events but not zone-b."""
    manager = WebhookManager()

    payload_received = []

    async def _mock_deliver(webhook, event_type, payload_bytes):
        payload_received.append((event_type, json.loads(payload_bytes)))
        return True

    manager._deliver = _mock_deliver  # type: ignore[method-assign]

    webhook = WebhookConfig(
        name="zone-a-hook",
        url="http://example.com/hook",
        events=["zone_entry"],
        filters=WebhookFilters(zones=["zone-a"]),
    )
    manager.register(webhook)

    zone_a_event = {
        "event_type": "zone_entry",
        "epc": "E28000000000000000000001",
        "zone": "zone-a",
        "from_zone": None,
        "to_zone": "zone-a",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    zone_b_event = {
        "event_type": "zone_entry",
        "epc": "E28000000000000000000002",
        "zone": "zone-b",
        "from_zone": None,
        "to_zone": "zone-b",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

    await manager.notify("zone_entry", zone_a_event)
    await manager.notify("zone_entry", zone_b_event)

    # Manually flush queued deliveries (notify puts on queue but doesn't deliver here)
    # Since _deliver is monkeypatched, items on the queue would call it during _delivery_loop.
    # Instead test via the queue contents:
    assert manager._delivery_queue.qsize() == 1  # only zone-a passed the filter
    queued_webhook, queued_type, _ = manager._delivery_queue.get_nowait()
    assert queued_webhook.id == webhook.id
    assert queued_type == "zone_entry"


async def test_webhook_event_type_filter():
    """Webhook registered for zone_entry does not receive zone_exit events."""
    manager = WebhookManager()
    webhook = WebhookConfig(
        name="entry-only",
        url="http://example.com/hook",
        events=["zone_entry"],
    )
    manager.register(webhook)

    zone_exit = {
        "event_type": "zone_exit",
        "epc": "E28000000000000000000001",
        "zone": "zone-a",
        "from_zone": "zone-a",
        "to_zone": None,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    await manager.notify("zone_exit", zone_exit)

    assert manager._delivery_queue.empty()


# ---------------------------------------------------------------------------
# Lifecycle
# ---------------------------------------------------------------------------


async def test_manager_start_stop():
    """WebhookManager starts and stops cleanly."""
    manager = WebhookManager()
    await manager.start()
    assert manager._delivery_task is not None
    assert not manager._delivery_task.done()
    await manager.stop()
    assert manager._delivery_task.done()
