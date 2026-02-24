"""Unit tests for SubscriptionManager (SSE + WebSocket fan-out)."""

from __future__ import annotations

import asyncio

import pytest

from rfid_middleware.api.subscriptions import SubscriptionManager
from tests.helpers import make_event


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_manager(max_queue_size: int = 100) -> SubscriptionManager:
    return SubscriptionManager(max_queue_size=max_queue_size)


# ---------------------------------------------------------------------------
# SSE subscription lifecycle
# ---------------------------------------------------------------------------


def test_subscribe_returns_unique_ids() -> None:
    mgr = _make_manager()
    sub_id1, _ = mgr.subscribe()
    sub_id2, _ = mgr.subscribe()
    assert sub_id1 != sub_id2


def test_active_count_tracks_subscriptions() -> None:
    mgr = _make_manager()
    assert mgr.active_count() == 0
    sub_id1, _ = mgr.subscribe()
    assert mgr.active_count() == 1
    sub_id2, _ = mgr.subscribe()
    assert mgr.active_count() == 2
    mgr.unsubscribe(sub_id1)
    assert mgr.active_count() == 1
    mgr.unsubscribe(sub_id2)
    assert mgr.active_count() == 0


def test_unsubscribe_nonexistent_is_noop() -> None:
    mgr = _make_manager()
    mgr.unsubscribe("does-not-exist")  # must not raise


# ---------------------------------------------------------------------------
# SSE publish
# ---------------------------------------------------------------------------


def test_subscribe_and_publish_delivers_event() -> None:
    """Subscribe, publish an event, assert it appears in the queue."""
    mgr = _make_manager()
    sub_id, queue = mgr.subscribe()
    event = make_event()

    mgr.publish(event)

    received = queue.get_nowait()
    assert received is event
    mgr.unsubscribe(sub_id)


def test_publish_after_unsubscribe_does_not_deliver() -> None:
    """Unsubscribe before publish — queue stays empty."""
    mgr = _make_manager()
    sub_id, queue = mgr.subscribe()
    mgr.unsubscribe(sub_id)

    mgr.publish(make_event())

    assert queue.empty()


def test_multiple_subscribers_all_receive_event() -> None:
    """Three subscriptions — all receive the same event."""
    mgr = _make_manager()
    queues = []
    ids = []
    for _ in range(3):
        sub_id, q = mgr.subscribe()
        ids.append(sub_id)
        queues.append(q)

    event = make_event()
    mgr.publish(event)

    for q in queues:
        received = q.get_nowait()
        assert received is event

    for sub_id in ids:
        mgr.unsubscribe(sub_id)


def test_publish_filters_by_epc() -> None:
    """Subscribe with filter_epc=X — only events matching X are delivered."""
    mgr = _make_manager()
    target_epc = "E28000000000000000000001"
    other_epc = "E28000000000000000000002"
    _, q_filtered = mgr.subscribe(filter_epc=target_epc)
    _, q_unfiltered = mgr.subscribe()

    event_match = make_event(epc=target_epc)
    event_no_match = make_event(epc=other_epc)
    mgr.publish(event_match)
    mgr.publish(event_no_match)

    # Filtered queue: only the matching event
    assert q_filtered.qsize() == 1
    assert q_filtered.get_nowait().epc == target_epc

    # Unfiltered queue: both events
    assert q_unfiltered.qsize() == 2


def test_publish_filters_by_zone() -> None:
    """Subscribe with filter_zone='A' — only events in zone A are delivered."""
    mgr = _make_manager()
    _, q_filtered = mgr.subscribe(filter_zone="zone-a")
    _, q_all = mgr.subscribe()

    event_a = make_event()
    event_a.zone = "zone-a"  # type: ignore[attr-defined]
    event_b = make_event()
    event_b.zone = "zone-b"  # type: ignore[attr-defined]

    mgr.publish(event_a)
    mgr.publish(event_b)

    assert q_filtered.qsize() == 1
    assert q_filtered.get_nowait().zone == "zone-a"
    assert q_all.qsize() == 2


def test_full_queue_drops_events_without_blocking() -> None:
    """A full queue drops events; the pipeline is never blocked."""
    mgr = _make_manager(max_queue_size=2)
    _, queue = mgr.subscribe()

    # Publish 5 events — 2 fit, 3 are silently dropped
    for i in range(5):
        mgr.publish(make_event(epc=f"E280{i:020d}"))

    assert queue.qsize() == 2  # oldest 2 kept, 3 dropped


# ---------------------------------------------------------------------------
# WebSocket subscription lifecycle
# ---------------------------------------------------------------------------


def test_ws_subscribe_returns_unique_ids() -> None:
    mgr = _make_manager()
    id1, _ = mgr.subscribe_ws()
    id2, _ = mgr.subscribe_ws()
    assert id1 != id2
    assert mgr.ws_active_count() == 2


def test_ws_unsubscribe_decrements_count() -> None:
    mgr = _make_manager()
    sub_id, _ = mgr.subscribe_ws()
    assert mgr.ws_active_count() == 1
    mgr.unsubscribe_ws(sub_id)
    assert mgr.ws_active_count() == 0


def test_ws_publish_tag_read_delivers_to_read_subscriber() -> None:
    """WS subscription with event_types=['read'] receives TagReadEvent."""
    mgr = _make_manager()
    sub_id, queue = mgr.subscribe_ws(event_types=["read"])
    event = make_event()

    mgr.publish(event)

    item = queue.get_nowait()
    from rfid_middleware.pipeline.base import TagReadEvent

    assert isinstance(item, TagReadEvent)
    assert item.epc == event.epc
    mgr.unsubscribe_ws(sub_id)


def test_ws_publish_tag_read_filtered_by_event_type() -> None:
    """WS subscription with event_types=['zone_entry'] does NOT receive tag reads."""
    mgr = _make_manager()
    _, queue = mgr.subscribe_ws(event_types=["zone_entry"])
    mgr.publish(make_event())
    assert queue.empty()


def test_ws_publish_zone_event_delivers_to_zone_subscriber() -> None:
    """publish_zone_event fans out (event_type, dict) tuples to WS queues."""
    mgr = _make_manager()
    sub_id, queue = mgr.subscribe_ws(event_types=["zone_entry"])
    from datetime import datetime, timezone

    zone_dict = {
        "event_type": "zone_entry",
        "epc": "E28000000000000000000001",
        "zone": "zone-a",
        "from_zone": None,
        "to_zone": "zone-a",
        "dwell_seconds": None,
        "timestamp": datetime.now(timezone.utc),
    }
    mgr.publish_zone_event("zone_entry", zone_dict)

    item = queue.get_nowait()
    assert item == ("zone_entry", zone_dict)
    mgr.unsubscribe_ws(sub_id)


def test_ws_zone_filter_receives_matching_zone_only() -> None:
    """WS with filter_zone='zone-a' only receives events that involve zone-a."""
    mgr = _make_manager()
    from datetime import datetime, timezone

    _, q_a = mgr.subscribe_ws(filter_zone="zone-a")
    _, q_all = mgr.subscribe_ws()

    zone_a_event = {
        "event_type": "zone_entry",
        "epc": "E28000000000000000000001",
        "zone": "zone-a",
        "from_zone": None,
        "to_zone": "zone-a",
        "timestamp": datetime.now(timezone.utc),
    }
    zone_b_event = {
        "event_type": "zone_entry",
        "epc": "E28000000000000000000002",
        "zone": "zone-b",
        "from_zone": None,
        "to_zone": "zone-b",
        "timestamp": datetime.now(timezone.utc),
    }
    mgr.publish_zone_event("zone_entry", zone_a_event)
    mgr.publish_zone_event("zone_entry", zone_b_event)

    assert q_a.qsize() == 1
    assert q_all.qsize() == 2


def test_ws_full_queue_drops_silently() -> None:
    """Full WS queue drops new events without blocking."""
    mgr = _make_manager(max_queue_size=2)
    _, queue = mgr.subscribe_ws(event_types=["read"])

    for i in range(5):
        mgr.publish(make_event(epc=f"E280{i:020d}"))

    assert queue.qsize() == 2


def test_ws_no_event_type_filter_receives_all() -> None:
    """WS subscription with no event_types filter receives all types."""
    mgr = _make_manager()
    from datetime import datetime, timezone

    sub_id, queue = mgr.subscribe_ws()  # no filter

    # Tag read event
    mgr.publish(make_event())
    # Zone event
    mgr.publish_zone_event(
        "zone_exit",
        {
            "event_type": "zone_exit",
            "epc": "E28000000000000000000001",
            "zone": "zone-a",
            "from_zone": "zone-a",
            "to_zone": None,
            "dwell_seconds": 60.0,
            "timestamp": datetime.now(timezone.utc),
        },
    )

    assert queue.qsize() == 2
    mgr.unsubscribe_ws(sub_id)


# ---------------------------------------------------------------------------
# set_webhook_manager wiring
# ---------------------------------------------------------------------------


async def test_set_webhook_manager_schedules_notify() -> None:
    """When a webhook manager is wired in, publish() schedules a notify task."""
    from unittest.mock import AsyncMock, MagicMock

    mgr = _make_manager()
    mock_wh_mgr = MagicMock()
    mock_wh_mgr.notify = AsyncMock()
    mgr.set_webhook_manager(mock_wh_mgr)

    event = make_event()
    mgr.publish(event)

    # Yield to the event loop so the scheduled task runs
    await asyncio.sleep(0)

    mock_wh_mgr.notify.assert_called_once_with("tag_first_seen", event)
