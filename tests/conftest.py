"""Shared test fixtures and helpers."""

from __future__ import annotations

import pytest
from httpx import ASGITransport, AsyncClient

from rfid_middleware.api.app import create_app
from rfid_middleware.pipeline.base import PipelineStage, TagReadEvent


class CollectingStage(PipelineStage):
    """Test pipeline stage that collects every event for later assertion.

    Register an instance of this as the sole stage in a PipelineEngine during
    integration tests, then inspect ``self.events`` after the test runs.
    """

    def __init__(self) -> None:
        self.events: list[TagReadEvent] = []

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        """Append all incoming events to the internal list and pass them through."""
        self.events.extend(events)
        return events


@pytest.fixture
def app():
    return create_app()


@pytest.fixture
async def client(app):
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac
