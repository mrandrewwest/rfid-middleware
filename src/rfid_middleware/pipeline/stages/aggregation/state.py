"""In-memory tag state store — tracks which zone each tag is currently in."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any


@dataclass
class TagPresence:
    """Live presence record for a tag currently tracked inside a zone.

    ``dwell_seconds`` is computed from ``entered_at`` on each access so callers
    always get an up-to-date value without needing to store it.
    """

    epc: str
    zone: str
    entered_at: datetime
    last_seen_at: datetime
    read_count: int = 1
    last_rssi: float = 0.0
    sku: str | None = None
    product_name: str | None = None
    # Stored as Any to avoid importing EnrichmentData here (circular-import risk).
    enrichment: Any | None = None

    @property
    def dwell_seconds(self) -> float:
        """Elapsed seconds since the tag entered this zone."""
        now = datetime.now(tz=timezone.utc)
        entered = self.entered_at
        # Guard against naive timestamps (treat as UTC).
        if entered.tzinfo is None:
            entered = entered.replace(tzinfo=timezone.utc)
        return max(0.0, (now - entered).total_seconds())


class TagStateStore:
    """Registry of tags currently present in zones.

    Designed for single-threaded asyncio access — the event loop never
    context-switches inside a non-awaited method, so no locking is needed.
    """

    def __init__(self) -> None:
        self._tags: dict[str, TagPresence] = {}

    # ------------------------------------------------------------------
    # Reads
    # ------------------------------------------------------------------

    def get(self, epc: str) -> TagPresence | None:
        """Return the current presence record for *epc*, or None."""
        return self._tags.get(epc)

    def get_all(self) -> list[TagPresence]:
        """Return all currently tracked tags (snapshot copy)."""
        return list(self._tags.values())

    def get_by_zone(self, zone: str) -> list[TagPresence]:
        """Return all tags currently in *zone*."""
        return [t for t in self._tags.values() if t.zone == zone]

    def count_by_zone(self, zone: str) -> int:
        """Return the number of tags currently in *zone*."""
        return sum(1 for t in self._tags.values() if t.zone == zone)

    def active_count(self) -> int:
        """Return the total number of currently tracked tags."""
        return len(self._tags)

    def search(
        self,
        epc_prefix: str | None = None,
        zone: str | None = None,
    ) -> list[TagPresence]:
        """Return tags matching optional EPC prefix and/or zone filters."""
        results: list[TagPresence] = list(self._tags.values())
        if zone is not None:
            results = [t for t in results if t.zone == zone]
        if epc_prefix is not None:
            prefix_upper = epc_prefix.upper()
            results = [t for t in results if t.epc.startswith(prefix_upper)]
        return results

    # ------------------------------------------------------------------
    # Writes
    # ------------------------------------------------------------------

    def update_or_create(
        self,
        epc: str,
        zone: str,
        timestamp: datetime,
        rssi: float,
        sku: str | None = None,
        product_name: str | None = None,
        enrichment: Any | None = None,
    ) -> tuple[TagPresence, bool]:
        """Update an existing tag presence or create a new one.

        Returns ``(presence, is_new_entry)`` where ``is_new_entry`` is ``True``
        when the tag was not previously tracked **in this zone** (either a brand-new
        tag or one that transitioned from a different zone).
        """
        existing = self._tags.get(epc)
        if existing is not None and existing.zone == zone:
            # Same zone — just refresh the last-seen values.
            existing.last_seen_at = timestamp
            existing.read_count += 1
            existing.last_rssi = rssi
            if enrichment is not None:
                existing.enrichment = enrichment
                existing.sku = sku
                existing.product_name = product_name
            return existing, False

        # New tag or zone transition — create a fresh presence record.
        presence = TagPresence(
            epc=epc,
            zone=zone,
            entered_at=timestamp,
            last_seen_at=timestamp,
            read_count=1,
            last_rssi=rssi,
            sku=sku,
            product_name=product_name,
            enrichment=enrichment,
        )
        self._tags[epc] = presence
        return presence, True

    def remove(self, epc: str) -> TagPresence | None:
        """Remove a tag from the store and return its last presence, or None."""
        return self._tags.pop(epc, None)
