"""Subscription manager for real-time SSE and WebSocket clients."""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from rfid_middleware.pipeline.base import TagReadEvent

if TYPE_CHECKING:
    from rfid_middleware.api.webhooks.manager import WebhookManager


@dataclass
class _Subscription:
    """Internal state for a single SSE subscription."""

    sub_id: str
    filter_epc: str | None
    filter_zone: str | None
    queue: asyncio.Queue  # asyncio.Queue[TagReadEvent] — not generic at runtime


@dataclass
class _WsSubscription:
    """Internal state for a single WebSocket subscription.

    The queue holds items of type ``TagReadEvent`` (for tag-read events) or
    ``tuple[str, dict]`` for zone events (event_type, event_dict).  The
    WebSocket handler inspects the item type to build the correct envelope.
    """

    sub_id: str
    filter_epc: str | None
    filter_zone: str | None
    event_types: frozenset[str] | None  # None = all event types
    queue: asyncio.Queue  # asyncio.Queue[TagReadEvent | tuple[str, dict]]


class SubscriptionManager:
    """Manages real-time event subscriptions for SSE and WebSocket clients.

    **SSE subscriptions** (created via :meth:`subscribe`) receive
    :class:`TagReadEvent` objects on their queue.  Used by the tag reads SSE
    streaming endpoint.

    **WebSocket subscriptions** (created via :meth:`subscribe_ws`) receive
    either a :class:`TagReadEvent` (for ``"read"`` events) or a
    ``tuple[str, dict]`` (event_type, event_dict) for zone events.  The
    WebSocket handler in ``api/routes/websocket.py`` inspects the item type.

    Fan-out uses ``put_nowait`` so :meth:`publish` and
    :meth:`publish_zone_event` are synchronous and never block.  Events are
    silently dropped for queues that are full (slow consumers) to prevent
    back-pressure on the pipeline.

    An optional *webhook_manager* can be wired in after construction via
    :meth:`set_webhook_manager`.  When set, :meth:`publish` schedules a
    ``notify("tag_first_seen", event)`` task for every tag read that passes
    through.  The webhook manager's internal filter then decides whether any
    registered webhooks should receive the event.
    """

    def __init__(self, max_queue_size: int = 1000) -> None:
        self._subscriptions: dict[str, _Subscription] = {}
        self._ws_subscriptions: dict[str, _WsSubscription] = {}
        self._max_queue_size = max_queue_size
        self._webhook_manager: WebhookManager | None = None

    def set_webhook_manager(self, webhook_manager: WebhookManager) -> None:
        """Wire in the WebhookManager so tag reads can trigger tag_first_seen webhooks."""
        self._webhook_manager = webhook_manager

    # ------------------------------------------------------------------
    # SSE subscription lifecycle
    # ------------------------------------------------------------------

    def subscribe(
        self,
        filter_epc: str | None = None,
        filter_zone: str | None = None,
    ) -> tuple[str, asyncio.Queue]:
        """Create a new SSE subscription with optional EPC and zone filters.

        Returns ``(subscription_id, queue)``.  The queue holds
        :class:`TagReadEvent` objects.  The caller must call
        :meth:`unsubscribe` when done to avoid memory leaks.
        """
        sub_id = str(uuid.uuid4())
        queue: asyncio.Queue = asyncio.Queue(maxsize=self._max_queue_size)
        self._subscriptions[sub_id] = _Subscription(
            sub_id=sub_id,
            filter_epc=filter_epc,
            filter_zone=filter_zone,
            queue=queue,
        )
        return sub_id, queue

    def unsubscribe(self, subscription_id: str) -> None:
        """Remove an SSE subscription and clean up its queue."""
        self._subscriptions.pop(subscription_id, None)

    # ------------------------------------------------------------------
    # WebSocket subscription lifecycle
    # ------------------------------------------------------------------

    def subscribe_ws(
        self,
        filter_epc: str | None = None,
        filter_zone: str | None = None,
        event_types: list[str] | None = None,
    ) -> tuple[str, asyncio.Queue]:
        """Create a new WebSocket subscription.

        *event_types* is a list of type strings to receive (``"read"``,
        ``"zone_entry"``, ``"zone_exit"``, ``"zone_transition"``).  ``None``
        means all types are accepted.

        Returns ``(subscription_id, queue)``.  The queue holds
        ``TagReadEvent | tuple[str, dict]`` items.  The caller must call
        :meth:`unsubscribe_ws` when done to avoid memory leaks.
        """
        sub_id = str(uuid.uuid4())
        queue: asyncio.Queue = asyncio.Queue(maxsize=self._max_queue_size)
        self._ws_subscriptions[sub_id] = _WsSubscription(
            sub_id=sub_id,
            filter_epc=filter_epc,
            filter_zone=filter_zone,
            event_types=frozenset(event_types) if event_types is not None else None,
            queue=queue,
        )
        return sub_id, queue

    def unsubscribe_ws(self, subscription_id: str) -> None:
        """Remove a WebSocket subscription and clean up its queue."""
        self._ws_subscriptions.pop(subscription_id, None)

    # ------------------------------------------------------------------
    # Fan-out
    # ------------------------------------------------------------------

    def publish(self, event: TagReadEvent) -> None:
        """Fan out a tag-read *event* to all matching SSE and WebSocket queues.

        Called from the pipeline (``DatabaseWriterStage.process``).  Uses
        ``put_nowait`` so this method is synchronous and never blocks.  Events
        are silently dropped for queues that are full (slow consumers) to
        prevent pipeline back-pressure.

        If a webhook manager has been wired in, a ``notify("tag_first_seen")``
        task is scheduled for webhooks configured to receive that event type.
        """
        event_zone: str | None = getattr(event, "zone", None)

        # SSE fan-out (unchanged from original behaviour).
        for sub in list(self._subscriptions.values()):
            if sub.filter_epc is not None and event.epc != sub.filter_epc:
                continue
            if sub.filter_zone is not None and event_zone != sub.filter_zone:
                continue
            try:
                sub.queue.put_nowait(event)
            except asyncio.QueueFull:
                pass  # Drop — never block the pipeline for a slow consumer

        # WebSocket fan-out for "read" event type.
        for ws_sub in list(self._ws_subscriptions.values()):
            if ws_sub.event_types is not None and "read" not in ws_sub.event_types:
                continue
            if ws_sub.filter_epc is not None and event.epc != ws_sub.filter_epc:
                continue
            if ws_sub.filter_zone is not None and event_zone != ws_sub.filter_zone:
                continue
            try:
                ws_sub.queue.put_nowait(event)
            except asyncio.QueueFull:
                pass

        # Schedule tag_first_seen webhook notifications if any webhooks want them.
        if self._webhook_manager is not None:
            try:
                loop = asyncio.get_running_loop()
                loop.create_task(
                    self._webhook_manager.notify("tag_first_seen", event),
                    name="webhook_notify_tag_first_seen",
                )
            except RuntimeError:
                pass  # No running event loop — skip (shouldn't happen in async pipeline)

    def publish_zone_event(self, event_type: str, event_dict: dict[str, Any]) -> None:
        """Fan out a zone event to all matching WebSocket subscription queues.

        Items placed on the queue are ``tuple[str, dict]`` — the WebSocket
        handler inspects the type to choose the right serialisation path.

        Zone event dicts may reference up to three zone names (``zone``,
        ``from_zone``, ``to_zone``); the filter matches if the subscription's
        ``filter_zone`` appears in any of them.
        """
        event_epc: str | None = event_dict.get("epc")

        for ws_sub in list(self._ws_subscriptions.values()):
            if ws_sub.event_types is not None and event_type not in ws_sub.event_types:
                continue
            if ws_sub.filter_epc is not None and event_epc != ws_sub.filter_epc:
                continue
            if ws_sub.filter_zone is not None:
                relevant_zones: set[str] = {
                    z
                    for z in (
                        event_dict.get("zone"),
                        event_dict.get("from_zone"),
                        event_dict.get("to_zone"),
                    )
                    if z is not None
                }
                if ws_sub.filter_zone not in relevant_zones:
                    continue
            try:
                ws_sub.queue.put_nowait((event_type, event_dict))
            except asyncio.QueueFull:
                pass

    # ------------------------------------------------------------------
    # Counters
    # ------------------------------------------------------------------

    def active_count(self) -> int:
        """Return the number of active SSE subscriptions."""
        return len(self._subscriptions)

    def ws_active_count(self) -> int:
        """Return the number of active WebSocket subscriptions."""
        return len(self._ws_subscriptions)
