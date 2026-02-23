"""Tests for application startup/shutdown lifecycle and lifespan-aware health checks.

Note: httpx.AsyncClient with ASGITransport does not send ASGI lifespan events, so the
lifespan is triggered manually via ``async with lifespan(app):`` in each test.  httpx is
still used for all HTTP-level assertions.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

import aiomqtt
import httpx
import pytest

from rfid_middleware.api.app import create_app
from rfid_middleware.main import lifespan


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _failing_mqtt_client() -> MagicMock:
    """Return an aiomqtt.Client mock whose __aenter__ raises MqttError immediately."""
    cm = MagicMock()
    cm.__aenter__ = AsyncMock(side_effect=aiomqtt.MqttError("connection refused"))
    cm.__aexit__ = AsyncMock(return_value=False)
    return cm


def _http_client(app) -> httpx.AsyncClient:
    """Return an httpx AsyncClient pointed at an ASGI app (no lifespan events sent)."""
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
    )


# Common patches that stub out external I/O so every test stays unit-scoped.
_IO_PATCHES = (
    "rfid_middleware.main.init_engine",
    "rfid_middleware.main.setup_logging",
)

# Patch applied to every test that invokes the lifespan to prevent
# get_session_factory() from asserting that the DB engine is initialized
# (init_engine is mocked so it never sets the module-level _session_factory).
_SESSION_FACTORY_PATCH = "rfid_middleware.main.get_session_factory"


def _mock_item_repo() -> MagicMock:
    """Return a mock ItemMasterRepository with get_all_as_dict as an AsyncMock.

    The enrichment stage calls get_all_as_dict() during start() preload.
    Without this, the patched session factory would be exercised through real
    repository code, causing AttributeErrors on un-configured mock chains.
    """
    repo = MagicMock()
    repo.get_all_as_dict = AsyncMock(return_value={})
    return repo


def _mock_tag_read_repo() -> MagicMock:
    """Return a mock TagReadRepository with delete_older_than as an AsyncMock.

    RetentionManager.start() calls delete_older_than() at startup (run_at_startup=True).
    Without this, the real method is invoked against the mock session factory,
    producing RuntimeWarnings about unawaited coroutines.
    """
    repo = MagicMock()
    repo.delete_older_than = AsyncMock(return_value=0)
    return repo


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_health_endpoint_present_during_startup():
    """/health returns 200 with mqtt_connected=False when the broker is unreachable."""
    app = create_app(lifespan=lifespan)

    with (
        patch("rfid_middleware.ingest.mqtt_subscriber.aiomqtt.Client", return_value=_failing_mqtt_client()),
        patch("rfid_middleware.main.init_engine"),
        patch("rfid_middleware.main.close_engine", new_callable=AsyncMock),
        patch("rfid_middleware.main.setup_logging"),
        patch(_SESSION_FACTORY_PATCH),
        patch("rfid_middleware.main.ItemMasterRepository", return_value=_mock_item_repo()),
        patch("rfid_middleware.main.TagReadRepository", return_value=_mock_tag_read_repo()),
    ):
        async with lifespan(app):
            async with _http_client(app) as client:
                response = await client.get("/health")

    assert response.status_code == 200
    body = response.json()
    assert "mqtt_connected" in body
    assert "version" in body
    # Broker is unreachable so the subscriber never connects
    assert body["mqtt_connected"] is False


@pytest.mark.asyncio
async def test_ready_returns_503_when_mqtt_unavailable():
    """/ready returns HTTP 503 and identifies which dependencies are down."""
    app = create_app(lifespan=lifespan)

    with (
        patch("rfid_middleware.ingest.mqtt_subscriber.aiomqtt.Client", return_value=_failing_mqtt_client()),
        patch("rfid_middleware.main.init_engine"),
        patch("rfid_middleware.main.close_engine", new_callable=AsyncMock),
        patch("rfid_middleware.main.setup_logging"),
        patch(_SESSION_FACTORY_PATCH),
        patch("rfid_middleware.main.ItemMasterRepository", return_value=_mock_item_repo()),
        patch("rfid_middleware.main.TagReadRepository", return_value=_mock_tag_read_repo()),
        # Simulate DB connection failure (engine initialised but SELECT 1 fails)
        patch(
            "rfid_middleware.api.routes.health.get_session_factory",
            side_effect=AssertionError("not initialized"),
        ),
    ):
        async with lifespan(app):
            async with _http_client(app) as client:
                response = await client.get("/ready")

    assert response.status_code == 503
    body = response.json()
    assert body["status"] == "not_ready"
    assert body["checks"]["mqtt"] == "unavailable"
    assert body["checks"]["database"] == "unavailable"


@pytest.mark.asyncio
async def test_shutdown_calls_subscriber_stop():
    """subscriber.stop() is awaited exactly once when the app shuts down."""
    mock_subscriber = MagicMock()
    mock_subscriber.is_connected = False
    mock_subscriber.start = AsyncMock()
    mock_subscriber.stop = AsyncMock()

    app = create_app(lifespan=lifespan)

    with (
        patch("rfid_middleware.main.MqttSubscriber", return_value=mock_subscriber),
        patch("rfid_middleware.main.init_engine"),
        patch("rfid_middleware.main.close_engine", new_callable=AsyncMock),
        patch("rfid_middleware.main.setup_logging"),
        patch(_SESSION_FACTORY_PATCH),
        patch("rfid_middleware.main.ItemMasterRepository", return_value=_mock_item_repo()),
        patch("rfid_middleware.main.TagReadRepository", return_value=_mock_tag_read_repo()),
    ):
        async with lifespan(app):
            async with _http_client(app) as client:
                response = await client.get("/health")
                assert response.status_code == 200
        # Lifespan cleanup runs on exit of the outer async with

    mock_subscriber.stop.assert_awaited_once()


@pytest.mark.asyncio
async def test_subscriber_stored_on_app_state():
    """app.state.mqtt_subscriber reflects the subscriber, and its is_connected is surfaced."""
    mock_subscriber = MagicMock()
    mock_subscriber.is_connected = True
    mock_subscriber.start = AsyncMock()
    mock_subscriber.stop = AsyncMock()

    app = create_app(lifespan=lifespan)

    with (
        patch("rfid_middleware.main.MqttSubscriber", return_value=mock_subscriber),
        patch("rfid_middleware.main.init_engine"),
        patch("rfid_middleware.main.close_engine", new_callable=AsyncMock),
        patch("rfid_middleware.main.setup_logging"),
        patch(_SESSION_FACTORY_PATCH),
        patch("rfid_middleware.main.ItemMasterRepository", return_value=_mock_item_repo()),
        patch("rfid_middleware.main.TagReadRepository", return_value=_mock_tag_read_repo()),
    ):
        async with lifespan(app):
            async with _http_client(app) as client:
                response = await client.get("/health")

    assert response.status_code == 200
    body = response.json()
    assert body["mqtt_connected"] is True
    assert app.state.mqtt_subscriber is mock_subscriber
