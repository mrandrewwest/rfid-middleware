"""Aggregation pipeline stage — zone detection, tag state management, event emission."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

import structlog
from pydantic import BaseModel, Field

from rfid_middleware.pipeline.base import PipelineStage, TagReadEvent
from rfid_middleware.pipeline.stages.aggregation.state import TagPresence, TagStateStore
from rfid_middleware.pipeline.stages.aggregation.zones import ZoneMap

if TYPE_CHECKING:
    from rfid_middleware.api.subscriptions import SubscriptionManager
    from rfid_middleware.api.webhooks.manager import WebhookManager
    from rfid_middleware.database.repositories.zone_events import ZoneEventRepository


class AggregationConfig(BaseModel):
    """Configuration for the aggregation pipeline stage."""

    # Zone definitions — each dict is passed to ZoneConfig(**cfg).
    zones: list[dict[str, Any]] = Field(default_factory=list)
    # Tags not seen within this window are evicted from the state store.
    tag_timeout_seconds: float = 300.0


class AggregationStage(PipelineStage):
    """Determines which zone each tag read belongs to, maintains live tag state,
    and persists zone entry / exit / transition events to the database.

    The two primary attributes used by the API layer are:

    * ``zone_map`` — the immutable ZoneMap built from config.
    * ``tag_state_store`` — the live TagStateStore updated per processed event.

    Zone detection: for each event, ``zone_map.find_zone_for_reader()`` is called
    with the event's ``reader_name`` and ``antenna_port``.  The first matching zone
    is assigned to the event (``event.zone``).  If no zone matches, ``event.zone``
    is set to ``None`` and the event passes through without updating state.

    Zone events are persisted asynchronously via fire-and-forget ``asyncio.Task``
    calls so they never block the pipeline.  Errors are logged but not propagated.
    """

    def __init__(
        self,
        config: AggregationConfig,
        zone_event_repo: ZoneEventRepository | None = None,
        subscription_manager: SubscriptionManager | None = None,
        webhook_manager: WebhookManager | None = None,
    ) -> None:
        self.config = config
        self.zone_map: ZoneMap = ZoneMap.from_config(config.zones)
        self.tag_state_store: TagStateStore = TagStateStore()
        self._zone_event_repo = zone_event_repo
        self._subscription_manager = subscription_manager
        self._webhook_manager = webhook_manager
        self._log = structlog.get_logger(__name__)
        self._timeout_task: asyncio.Task | None = None

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Start the background tag-timeout eviction loop."""
        if self.config.tag_timeout_seconds > 0:
            self._timeout_task = asyncio.create_task(
                self._timeout_loop(), name="aggregation_timeout"
            )
        self._log.info(
            "aggregation_stage_started",
            zone_count=len(self.zone_map.all_zones()),
            tag_timeout_seconds=self.config.tag_timeout_seconds,
        )

    async def stop(self) -> None:
        """Cancel the timeout loop and log final state."""
        if self._timeout_task is not None:
            self._timeout_task.cancel()
            try:
                await self._timeout_task
            except asyncio.CancelledError:
                pass
        self._log.info(
            "aggregation_stage_stopped",
            active_tags=self.tag_state_store.active_count(),
        )

    # ------------------------------------------------------------------
    # Background: stale-tag eviction
    # ------------------------------------------------------------------

    async def _timeout_loop(self) -> None:
        """Periodically evict tags that have not been seen within the timeout window."""
        try:
            while True:
                # Run the eviction at half the timeout interval so we don't over-wait.
                await asyncio.sleep(max(1.0, self.config.tag_timeout_seconds / 2))
                self._expire_stale_tags()
        except asyncio.CancelledError:
            raise

    def _expire_stale_tags(self) -> None:
        now = datetime.now(tz=timezone.utc)
        timeout = self.config.tag_timeout_seconds
        expired: list[str] = []

        for epc, presence in list(self.tag_state_store._tags.items()):
            last_seen = presence.last_seen_at
            if last_seen.tzinfo is None:
                last_seen = last_seen.replace(tzinfo=timezone.utc)
            if (now - last_seen).total_seconds() >= timeout:
                expired.append(epc)

        for epc in expired:
            self.tag_state_store.remove(epc)

        if expired:
            self._log.debug("aggregation_tags_expired", count=len(expired))

    # ------------------------------------------------------------------
    # Pipeline processing
    # ------------------------------------------------------------------

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        """Assign zones, update the tag state store, and emit zone events."""
        zone_event_dicts: list[dict[str, Any]] = []

        for event in events:
            zone_name = self.zone_map.find_zone_for_reader(
                event.reader_name, event.antenna_port
            )
            # Attach zone to the event so downstream stages (db_writer) can persist it.
            event.zone = zone_name

            if zone_name is None:
                # Not in a tracked zone — pass through without state update.
                continue

            enrichment = event.enrichment
            sku = enrichment.sku if enrichment else None
            product_name = enrichment.product_name if enrichment else None
            enrichment_dict = enrichment.model_dump() if enrichment else None

            current: TagPresence | None = self.tag_state_store.get(event.epc)

            if current is not None and current.zone != zone_name:
                # Zone transition — record exit from the old zone.
                dwell = current.dwell_seconds
                zone_event_dicts.append(
                    self._make_exit_event(event, current.zone, zone_name, dwell, current.read_count, enrichment_dict)
                )
                zone_event_dicts.append(
                    self._make_transition_event(event, current.zone, zone_name, dwell, current.read_count, enrichment_dict)
                )

            _, is_new_entry = self.tag_state_store.update_or_create(
                epc=event.epc,
                zone=zone_name,
                timestamp=event.timestamp,
                rssi=event.rssi,
                sku=sku,
                product_name=product_name,
                enrichment=enrichment,
            )

            if is_new_entry:
                from_zone = current.zone if current is not None else None
                zone_event_dicts.append(
                    self._make_entry_event(event, zone_name, from_zone, enrichment_dict)
                )

        # Fan-out zone events to WebSocket subscribers and webhook manager.
        for event_dict in zone_event_dicts:
            event_type = event_dict["event_type"]

            if self._subscription_manager is not None:
                self._subscription_manager.publish_zone_event(event_type, event_dict)

            if self._webhook_manager is not None:
                await self._webhook_manager.notify(event_type, event_dict)
                # tag_first_seen fires for brand-new zone entries (no prior zone).
                if event_type == "zone_entry" and event_dict.get("from_zone") is None:
                    await self._webhook_manager.notify("tag_first_seen", event_dict)

        if zone_event_dicts and self._zone_event_repo is not None:
            asyncio.create_task(
                self._persist_zone_events(zone_event_dicts),
                name="aggregation_persist_zone_events",
            )

        return events

    # ------------------------------------------------------------------
    # Zone event factories
    # ------------------------------------------------------------------

    @staticmethod
    def _make_entry_event(
        event: TagReadEvent,
        zone_name: str,
        from_zone: str | None,
        enrichment_dict: dict[str, Any] | None,
    ) -> dict[str, Any]:
        return {
            "event_type": "zone_entry",
            "epc": event.epc,
            "zone": zone_name,
            "from_zone": from_zone,
            "to_zone": zone_name,
            "dwell_seconds": None,
            "read_count": None,
            "rssi": event.rssi,
            "reader_name": event.reader_name,
            "antenna_port": event.antenna_port,
            "enrichment_data": enrichment_dict,
            "timestamp": event.timestamp,
        }

    @staticmethod
    def _make_exit_event(
        event: TagReadEvent,
        from_zone: str,
        to_zone: str,
        dwell: float,
        read_count: int,
        enrichment_dict: dict[str, Any] | None,
    ) -> dict[str, Any]:
        return {
            "event_type": "zone_exit",
            "epc": event.epc,
            "zone": from_zone,
            "from_zone": from_zone,
            "to_zone": to_zone,
            "dwell_seconds": dwell,
            "read_count": read_count,
            "rssi": event.rssi,
            "reader_name": event.reader_name,
            "antenna_port": event.antenna_port,
            "enrichment_data": enrichment_dict,
            "timestamp": event.timestamp,
        }

    @staticmethod
    def _make_transition_event(
        event: TagReadEvent,
        from_zone: str,
        to_zone: str,
        dwell: float,
        read_count: int,
        enrichment_dict: dict[str, Any] | None,
    ) -> dict[str, Any]:
        return {
            "event_type": "zone_transition",
            "epc": event.epc,
            "zone": None,
            "from_zone": from_zone,
            "to_zone": to_zone,
            "dwell_seconds": dwell,
            "read_count": read_count,
            "rssi": event.rssi,
            "reader_name": event.reader_name,
            "antenna_port": event.antenna_port,
            "enrichment_data": enrichment_dict,
            "timestamp": event.timestamp,
        }

    # ------------------------------------------------------------------
    # Async persistence helper
    # ------------------------------------------------------------------

    async def _persist_zone_events(self, events: list[dict[str, Any]]) -> None:
        try:
            await self._zone_event_repo.bulk_insert_raw(events)  # type: ignore[union-attr]
        except Exception:
            self._log.error(
                "aggregation_zone_event_persist_failed",
                count=len(events),
                exc_info=True,
            )
