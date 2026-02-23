"""Zone map — configuration and reader-to-zone lookup."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class ZoneConfig:
    """Configuration for a single RFID zone.

    ``readers`` and ``antenna_ports`` act as *allow* filters:

    - If ``readers`` is non-empty the event's ``reader_name`` must appear in it.
    - If ``antenna_ports`` is non-empty the event's ``antenna_port`` must appear in it.
    - If both lists are empty the zone matches every reader and port (catch-all).
    """

    name: str
    zone_type: str = "generic"
    description: str | None = None
    # Readers and antenna ports that map events into this zone.
    # Empty list = no filter for that dimension (match all).
    readers: list[str] = field(default_factory=list)
    antenna_ports: list[int] = field(default_factory=list)


class ZoneMap:
    """Immutable registry of all configured zones.

    Built once at startup from YAML config and injected into ``AggregationStage``.
    Zones are not added or removed at runtime.
    """

    def __init__(self, zones: list[ZoneConfig]) -> None:
        self._zones: dict[str, ZoneConfig] = {z.name: z for z in zones}

    # ------------------------------------------------------------------
    # Lookup helpers
    # ------------------------------------------------------------------

    def get(self, name: str) -> ZoneConfig | None:
        """Return the ZoneConfig for *name*, or None if not configured."""
        return self._zones.get(name)

    def all_zones(self) -> list[ZoneConfig]:
        """Return all configured zones in insertion order."""
        return list(self._zones.values())

    def names(self) -> list[str]:
        """Return all zone names."""
        return list(self._zones.keys())

    def __contains__(self, name: str) -> bool:
        return name in self._zones

    def find_zone_for_reader(self, reader_name: str, antenna_port: int) -> str | None:
        """Return the first zone whose reader/antenna filters match the given read.

        Returns ``None`` if no zone is configured or none of the configured zones
        match the reader name and antenna port.
        """
        for zone in self._zones.values():
            # If a readers allow-list is configured, the reader must be in it.
            if zone.readers and reader_name not in zone.readers:
                continue
            # If an antenna-port allow-list is configured, the port must be in it.
            if zone.antenna_ports and antenna_port not in zone.antenna_ports:
                continue
            return zone.name
        return None

    # ------------------------------------------------------------------
    # Factories
    # ------------------------------------------------------------------

    @classmethod
    def from_config(cls, zone_configs: list[dict]) -> ZoneMap:
        """Build a ZoneMap from a list of config dicts (e.g., from YAML)."""
        zones = [ZoneConfig(**cfg) for cfg in zone_configs]
        return cls(zones)

    @classmethod
    def empty(cls) -> ZoneMap:
        """Return an empty ZoneMap (no zones configured)."""
        return cls([])
