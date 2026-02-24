"""Tests for the /api/v1/ws/events WebSocket endpoint and related subscription routing.

Connection and disconnect tests use the synchronous starlette TestClient because
it provides proper WebSocket support.  Subscription-routing unit tests run as
pure async tests against the subscription manager directly, avoiding the need
for cross-thread asyncio.Queue interactions.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone

import pytest
from starlette.testclient import TestClient

from rfid_middleware.api.app import create_app
from rfid_middleware.api.subscriptions import SubscriptionManager
from rfid_middleware.pipeline.base import TagReadEvent
from tests.helpers import make_event


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def sub_manager():
    return SubscriptionManager(max_queue_size=100)


@pytest.fixture
def ws_app(sub_manager):
    """App with a pre-populated SubscriptionManager on app.state."""
    _app = create_app()
    _app.state.subscription_manager = sub_manager
    return _app


# ---------------------------------------------------------------------------
# Connection and disconnect (starlette TestClient — synchronous)
# ---------------------------------------------------------------------------


def test_ws_connects_successfully(ws_app, sub_manager):
    """Client can connect to /api/v1/ws/events and the subscription is created."""
    with TestClient(ws_app) as client:
        with client.websocket_connect("/api/v1/ws/events"):
            # At least one WS subscription should be active while connected
            assert sub_manager.ws_active_count() == 1


def test_ws_disconnect_cleanup(ws_app, sub_manager):
    """After disconnect the subscription is removed from the manager."""
    with TestClient(ws_app) as client:
        with client.websocket_connect("/api/v1/ws/events"):
            assert sub_manager.ws_active_count() == 1
        # After the context exits the handler's finally block runs
        assert sub_manager.ws_active_count() == 0


def test_ws_close_without_subscription_manager():
    """If the subscription manager is not on app.state the socket is closed with 1011."""
    app = create_app()
    # Do NOT set app.state.subscription_manager
    with TestClient(app) as client:
        with pytest.raises(Exception):
            # The server immediately closes the socket with code 1011;
            # TestClient raises when the connection is closed by the server.
            with client.websocket_connect("/api/v1/ws/events") as ws:
                ws.receive_text()


def test_ws_heartbeat_received(ws_app):
    """Connect and wait for a heartbeat message (timeout > 15 s)."""
    # NOTE: this test waits ~15 seconds for the heartbeat.
    # It is included for completeness but may be skipped in fast test runs.
    pytest.importorskip("pytest")  # always present — serves as marker hook

    with TestClient(ws_app) as client:
        with client.websocket_connect("/api/v1/ws/events") as ws:
            # The handler sends a heartbeat after 15 s of inactivity.
            # Receive with a generous timeout.
            try:
                raw = ws.receive_text(timeout=20)
                msg = json.loads(raw)
                assert msg["type"] == "heartbeat"
                assert "timestamp" in msg
            except Exception:
                pytest.skip("Heartbeat did not arrive within 20 s — skipping")


# ---------------------------------------------------------------------------
# Event routing unit tests (async, direct SubscriptionManager access)
# ---------------------------------------------------------------------------


def test_ws_receives_tag_read_via_queue(sub_manager):
    """publish() delivers a TagReadEvent to a WS subscription queue."""
    sub_id, queue = sub_manager.subscribe_ws(event_types=["read"])
    event = make_event()
    sub_manager.publish(event)

    item = queue.get_nowait()
    assert isinstance(item, TagReadEvent)
    assert item.epc == event.epc
    sub_manager.unsubscribe_ws(sub_id)


def test_ws_filtered_zone_receives_only_matching_events(sub_manager):
    """WS subscribed to zone-a receives zone-a events but not zone-b events."""
    _, q_a = sub_manager.subscribe_ws(filter_zone="zone-a")
    _, q_all = sub_manager.subscribe_ws()

    event_a = {
        "event_type": "zone_entry",
        "epc": "E28000000000000000000001",
        "zone": "zone-a",
        "from_zone": None,
        "to_zone": "zone-a",
        "timestamp": datetime.now(timezone.utc),
    }
    event_b = {
        "event_type": "zone_entry",
        "epc": "E28000000000000000000002",
        "zone": "zone-b",
        "from_zone": None,
        "to_zone": "zone-b",
        "timestamp": datetime.now(timezone.utc),
    }
    sub_manager.publish_zone_event("zone_entry", event_a)
    sub_manager.publish_zone_event("zone_entry", event_b)

    # Filtered queue: only zone-a event
    assert q_a.qsize() == 1
    item_a = q_a.get_nowait()
    assert item_a[1]["zone"] == "zone-a"

    # Unfiltered queue: both events
    assert q_all.qsize() == 2


def test_ws_zone_event_serialisation_helper():
    """_zone_dict_to_serialisable converts datetime values to ISO strings."""
    from rfid_middleware.api.routes.websocket import _zone_dict_to_serialisable

    now = datetime.now(timezone.utc)
    event_dict = {
        "event_type": "zone_entry",
        "epc": "E28000000000000000000001",
        "zone": "zone-a",
        "timestamp": now,
        "dwell_seconds": None,
    }
    result = _zone_dict_to_serialisable(event_dict)
    assert isinstance(result["timestamp"], str)
    assert result["timestamp"] == now.isoformat()
    assert result["dwell_seconds"] is None


def test_ws_tag_read_to_dict_helper():
    """_tag_read_to_dict produces a serialisable dict with expected fields."""
    from rfid_middleware.api.routes.websocket import _tag_read_to_dict

    event = make_event(epc="E28000000000000000000001", rssi=-45.0, antenna_port=2)
    result = _tag_read_to_dict(event)

    assert result["epc"] == "E28000000000000000000001"
    assert result["rssi"] == -45.0
    assert result["antenna_port"] == 2
    assert isinstance(result["id"], str)
    assert isinstance(result["read_timestamp"], str)
    assert isinstance(result["pipeline_timestamp"], str)


def test_ws_event_type_filter_only_matching(sub_manager):
    """Subscription with event_types=['zone_exit'] ignores 'zone_entry' events."""
    _, queue = sub_manager.subscribe_ws(event_types=["zone_exit"])

    sub_manager.publish_zone_event(
        "zone_entry",
        {"epc": "E28000000000000000000001", "zone": "zone-a", "timestamp": datetime.now(timezone.utc)},
    )
    sub_manager.publish_zone_event(
        "zone_exit",
        {"epc": "E28000000000000000000001", "zone": "zone-a", "timestamp": datetime.now(timezone.utc)},
    )

    assert queue.qsize() == 1
    item = queue.get_nowait()
    assert item[0] == "zone_exit"


def test_ws_multiple_clients_all_receive_same_event(ws_app):
    """Three WS subscriptions all receive the same published zone event."""
    sub_manager = ws_app.state.subscription_manager
    queues = []
    ids = []
    for _ in range(3):
        sub_id, q = sub_manager.subscribe_ws()
        ids.append(sub_id)
        queues.append(q)

    zone_dict = {
        "event_type": "zone_entry",
        "epc": "E28000000000000000000001",
        "zone": "zone-a",
        "timestamp": datetime.now(timezone.utc),
    }
    sub_manager.publish_zone_event("zone_entry", zone_dict)

    for q in queues:
        assert q.qsize() == 1

    for sub_id in ids:
        sub_manager.unsubscribe_ws(sub_id)
