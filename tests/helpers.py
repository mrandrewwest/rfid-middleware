"""Shared test helpers for the RFID middleware test suite."""

from __future__ import annotations

from datetime import datetime, timezone

from rfid_middleware.pipeline.base import TagReadEvent


def make_event(
    *,
    epc: str = "E28011700000021519A04BC8",
    antenna_port: int = 1,
    reader_name: str = "test-reader",
    rssi: float = -50.0,
    timestamp: datetime | None = None,
) -> TagReadEvent:
    """Create a TagReadEvent with sensible defaults for unit tests.

    All parameters are keyword-only. Provide only those you need to override.
    Default EPC starts with ``E280`` so include-mode EPC pattern tests work
    without a custom value.
    """
    return TagReadEvent(
        epc=epc,
        antenna_port=antenna_port,
        reader_name=reader_name,
        rssi=rssi,
        timestamp=timestamp or datetime.now(timezone.utc),
    )
