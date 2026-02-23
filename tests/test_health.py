"""Smoke tests for health endpoints (no lifespan — no real DB or MQTT)."""

from __future__ import annotations

import pytest

from rfid_middleware import __version__


@pytest.mark.asyncio
async def test_health_returns_healthy(client):
    response = await client.get("/health")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "healthy"
    assert body["mqtt_connected"] is False  # no subscriber on app.state
    assert body["version"] == __version__


@pytest.mark.asyncio
async def test_ready_returns_503_without_services(client):
    # Without lifespan, database engine is uninitialised and no MQTT subscriber exists.
    response = await client.get("/ready")
    assert response.status_code == 503
    body = response.json()
    assert body["status"] == "not_ready"
    assert body["checks"]["database"] == "unavailable"
    assert body["checks"]["mqtt"] == "unavailable"
