"""Enrichment pipeline stage — attaches item master metadata to tag read events."""

from __future__ import annotations

import asyncio
import time
from dataclasses import asdict, dataclass
from typing import Any, Literal

import structlog
from pydantic import BaseModel

from rfid_middleware.database.models import ItemMaster
from rfid_middleware.database.repositories.item_master import ItemMasterRepository
from rfid_middleware.observability.metrics import (
    enrichment_cache_refresh_seconds,
    enrichment_cache_size,
    enrichment_reads_enriched_total,
    enrichment_reads_filtered_total,
    enrichment_reads_not_found_total,
    enrichment_reads_received_total,
)
from rfid_middleware.pipeline.base import EnrichmentData, PipelineStage, TagReadEvent


class EnrichmentConfig(BaseModel):
    """Configuration for the enrichment stage."""

    cache_refresh_interval_seconds: float = 60.0
    unknown_epc_action: Literal["pass", "filter"] = "pass"
    preload_on_start: bool = True


@dataclass
class EnrichmentStats:
    received: int = 0
    enriched: int = 0
    not_found: int = 0
    filtered: int = 0


class EnrichmentStage(PipelineStage):
    """Attaches item master business metadata to tag read events.

    Maintains an in-memory cache of ``EnrichmentData`` instances keyed by EPC,
    populated from the database via ``ItemMasterRepository.get_all_as_dict()``.
    The cache is refreshed on a configurable background interval.

    Cache replacement is safe without an asyncio lock because Python's GIL
    ensures dict assignment (``self._cache = new_cache``) is atomic; no
    coroutine context-switch can occur mid-assignment.  The event-processing
    path only reads from ``_cache`` and never mutates it in place, so it always
    sees either the old dict or the new one — never a partially-written state.
    """

    def __init__(
        self,
        config: EnrichmentConfig,
        repository: ItemMasterRepository,
        logger: Any | None = None,
    ) -> None:
        self.config = config
        self._repository = repository
        self._log = logger or structlog.get_logger(__name__)
        self._cache: dict[str, EnrichmentData] = {}
        self._cache_size: int = 0
        self._last_refresh: float | None = None
        self._refresh_task: asyncio.Task | None = None
        self._stats = EnrichmentStats()

    @staticmethod
    def _item_to_enrichment(item: ItemMaster) -> EnrichmentData:
        """Convert an ItemMaster ORM row into an EnrichmentData value object."""
        return EnrichmentData(
            sku=item.sku,
            product_name=item.product_name,
            category=item.category,
            description=item.description,
            location=item.location,
            owner=item.owner,
            metadata=item.metadata_ or {},
            matched=True,
        )

    async def _refresh_cache(self) -> None:
        """Reload all active item master records from the database into the cache."""
        start = time.monotonic()
        items = await self._repository.get_all_as_dict()
        new_cache = {epc: self._item_to_enrichment(item) for epc, item in items.items()}
        elapsed = time.monotonic() - start

        # Atomic replacement — see class docstring for thread-safety rationale.
        self._cache = new_cache
        self._cache_size = len(new_cache)
        self._last_refresh = time.monotonic()

        enrichment_cache_size.set(self._cache_size)
        enrichment_cache_refresh_seconds.observe(elapsed)

        self._log.info(
            "enrichment_cache_refreshed",
            cache_size=self._cache_size,
            elapsed_seconds=round(elapsed, 4),
        )

    async def _refresh_loop(self) -> None:
        """Periodically refresh the item master cache; keep stale data on DB errors."""
        try:
            while True:
                await asyncio.sleep(self.config.cache_refresh_interval_seconds)
                try:
                    await self._refresh_cache()
                except Exception:
                    self._log.warning(
                        "enrichment_cache_refresh_failed",
                        cache_size=self._cache_size,
                        exc_info=True,
                    )
        except asyncio.CancelledError:
            raise

    async def start(self) -> None:
        """Optionally pre-load the cache, then start the background refresh task."""
        if self.config.preload_on_start:
            await self._refresh_cache()

        self._refresh_task = asyncio.create_task(
            self._refresh_loop(), name="enrichment_refresh"
        )
        self._log.info(
            "enrichment_stage_started",
            cache_size=self._cache_size,
            cache_refresh_interval_seconds=self.config.cache_refresh_interval_seconds,
            unknown_epc_action=self.config.unknown_epc_action,
            preload_on_start=self.config.preload_on_start,
        )

    async def stop(self) -> None:
        """Cancel the refresh task and log final statistics."""
        if self._refresh_task is not None:
            self._refresh_task.cancel()
            try:
                await self._refresh_task
            except asyncio.CancelledError:
                pass

        self._log.info(
            "enrichment_stage_stopped",
            cache_size=self._cache_size,
            received=self._stats.received,
            enriched=self._stats.enriched,
            not_found=self._stats.not_found,
            filtered=self._stats.filtered,
        )

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        """Attach item master metadata to each event; optionally drop unknown EPCs."""
        result: list[TagReadEvent] = []

        for event in events:
            self._stats.received += 1
            enrichment_reads_received_total.inc()

            cached = self._cache.get(event.epc)

            if cached is not None:
                event.enrichment = cached
                self._stats.enriched += 1
                enrichment_reads_enriched_total.inc()
                result.append(event)
            elif self.config.unknown_epc_action == "pass":
                event.enrichment = None
                self._stats.not_found += 1
                enrichment_reads_not_found_total.inc()
                result.append(event)
            else:  # "filter" — drop the event
                self._stats.filtered += 1
                enrichment_reads_filtered_total.inc()

        return result

    def get_stats(self) -> dict[str, int]:
        """Return a copy of the current enrichment statistics."""
        return asdict(self._stats)
