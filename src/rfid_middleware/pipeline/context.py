"""Plugin context — service bundle passed to pipeline plugins at construction."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import httpx
import structlog
from sqlalchemy.ext.asyncio import async_sessionmaker

from rfid_middleware.config.settings import AppSettings
from rfid_middleware.database.repositories.item_master import ItemMasterRepository
from rfid_middleware.database.repositories.tag_reads import TagReadRepository
from rfid_middleware.database.repositories.zone_events import ZoneEventRepository
from rfid_middleware.pipeline.base import EnrichmentData
from rfid_middleware.pipeline.stages.aggregation.zones import ZoneMap

if TYPE_CHECKING:
    from rfid_middleware.api.subscriptions import SubscriptionManager


@dataclass
class PluginContext:
    """Services available to pipeline plugins.

    Constructed once at startup and passed to every plugin stage at
    construction time.  Plugins receive a shared reference — they must
    **not** mutate shared state (e.g. ``enrichment_cache``, ``zone_map``).
    Use the provided repositories for any writes to the database.

    Optional fields (``enrichment_cache``, ``zone_map``) are ``None`` when
    the corresponding built-in stage is disabled or not yet initialised.
    Use :meth:`get_enrichment` and :meth:`resolve_zone` for safe access.
    """

    # ------------------------------------------------------------------
    # Database
    # ------------------------------------------------------------------

    #: Raw async session factory — use only when the higher-level repos
    #: don't cover your use-case (e.g. custom SQL queries).
    session_factory: async_sessionmaker  # type: ignore[type-arg]

    #: Pre-constructed repository for tag read history.
    tag_read_repo: TagReadRepository

    #: Pre-constructed repository for item master lookups and CRUD.
    item_master_repo: ItemMasterRepository

    #: Pre-constructed repository for zone event persistence.
    zone_event_repo: ZoneEventRepository

    # ------------------------------------------------------------------
    # External I/O
    # ------------------------------------------------------------------

    #: Shared async HTTP client for calls to readers or external services
    #: on the local network.  Uses a 5-second timeout by default.
    #: Do **not** close this client — it is shared across all plugins.
    http_client: httpx.AsyncClient

    # ------------------------------------------------------------------
    # Configuration and observability
    # ------------------------------------------------------------------

    #: Full application settings (YAML config + env overrides, read-only).
    app_settings: AppSettings

    #: Structlog bound logger.  Bind additional context with ``.bind()``.
    logger: Any  # structlog.stdlib.BoundLogger at runtime

    # ------------------------------------------------------------------
    # Real-time fan-out
    # ------------------------------------------------------------------

    #: Subscription manager — call ``publish(event)`` to push a
    #: :class:`~rfid_middleware.pipeline.base.TagReadEvent` to connected
    #: SSE and WebSocket clients.
    subscription_manager: SubscriptionManager  # type: ignore[type-arg]

    # ------------------------------------------------------------------
    # Optional shared state (may be None if stage is disabled)
    # ------------------------------------------------------------------

    #: Read-only snapshot of the in-memory enrichment cache (EPC → data).
    #: Updated in the background by the enrichment stage's refresh loop.
    #: ``None`` when the enrichment stage is not in the pipeline.
    enrichment_cache: dict[str, EnrichmentData] | None = field(default=None)

    #: Zone configuration built from YAML.  ``None`` when the aggregation
    #: stage is not in the pipeline.
    zone_map: ZoneMap | None = field(default=None)

    # ------------------------------------------------------------------
    # Convenience accessors
    # ------------------------------------------------------------------

    def get_enrichment(self, epc: str) -> EnrichmentData | None:
        """Look up enrichment data for an EPC.

        Returns ``None`` if the EPC is not found in the cache, or if the
        enrichment stage is not active (``enrichment_cache`` is ``None``).
        """
        if self.enrichment_cache is None:
            return None
        return self.enrichment_cache.get(epc)

    def resolve_zone(self, reader_name: str, antenna_port: int) -> str | None:
        """Resolve a reader + antenna port combination to a zone name.

        Returns ``None`` if the combination is not mapped to any configured
        zone, or if the aggregation stage is not active (``zone_map`` is
        ``None``).
        """
        if self.zone_map is None:
            return None
        return self.zone_map.find_zone_for_reader(reader_name, antenna_port)
