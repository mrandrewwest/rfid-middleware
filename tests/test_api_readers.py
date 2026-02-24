"""Tests for GET /api/v1/readers endpoints.

All tests are unit tests that mock the ReaderClient and inject reader
configuration via app.state.settings.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from httpx import ASGITransport, AsyncClient

from rfid_middleware.api.app import create_app
from rfid_middleware.config.settings import AppSettings, ReaderConfig
from rfid_middleware.readers.client import ReaderClientError


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_settings(readers: list[dict] | None = None) -> AppSettings:
    """Build an AppSettings with the given reader configs."""
    cfg_list = readers or []
    settings = AppSettings()
    settings.readers = [ReaderConfig(**r) for r in cfg_list]
    return settings


def _reader_cfg(name: str = "reader-1", host: str = "192.168.1.10") -> dict:
    return {"name": name, "host": host, "port": 14150, "preset": "max_throughput", "antennas": [1, 2]}


def _mock_client(status_details: dict | None = None, raises: ReaderClientError | None = None) -> MagicMock:
    """Return a mock ReaderClient."""
    client = MagicMock()
    client.connect = AsyncMock()
    client.close = AsyncMock()
    if raises is not None:
        client.get_status = AsyncMock(side_effect=raises)
        client.start_inventory = AsyncMock(side_effect=raises)
        client.stop_inventory = AsyncMock(side_effect=raises)
        client.get_config = AsyncMock(side_effect=raises)
        client.update_config = AsyncMock(side_effect=raises)
        client.configure_mqtt = AsyncMock(side_effect=raises)
    else:
        details = status_details or {"state": "running"}
        client.get_status = AsyncMock(return_value=details)
        client.start_inventory = AsyncMock(return_value={"status": "started"})
        client.stop_inventory = AsyncMock(return_value={"status": "stopped"})
        client.get_config = AsyncMock(return_value={"preset": "max_throughput"})
        client.update_config = AsyncMock(return_value={"status": "updated"})
        client.configure_mqtt = AsyncMock(return_value={"status": "configured"})
    return client


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def clear_client_cache():
    """Clear the module-level _clients cache before and after each test."""
    import rfid_middleware.api.routes.readers as readers_module

    readers_module._clients.clear()
    yield
    readers_module._clients.clear()


# ---------------------------------------------------------------------------
# GET /api/v1/readers
# ---------------------------------------------------------------------------


async def test_list_readers_returns_online_readers():
    """Mock reader client; assert readers listed with online=True."""
    app = create_app()
    app.state.settings = _make_settings([_reader_cfg("reader-1")])

    mock = _mock_client({"state": "running"})
    with patch("rfid_middleware.api.routes.readers.ReaderClient", return_value=mock):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.get("/api/v1/readers")

    assert resp.status_code == 200
    readers = resp.json()
    assert len(readers) == 1
    assert readers[0]["name"] == "reader-1"
    assert readers[0]["online"] is True
    assert readers[0]["details"] == {"state": "running"}


async def test_list_readers_offline_reader_is_not_500():
    """Unreachable reader shows online=False rather than failing the request."""
    app = create_app()
    app.state.settings = _make_settings([_reader_cfg("reader-1")])
    err = ReaderClientError("Connection refused", status_code=503)
    mock = _mock_client(raises=err)

    with patch("rfid_middleware.api.routes.readers.ReaderClient", return_value=mock):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.get("/api/v1/readers")

    assert resp.status_code == 200
    readers = resp.json()
    assert readers[0]["online"] is False
    assert readers[0]["error"] is not None


async def test_list_readers_empty_when_none_configured():
    """No readers configured → empty list."""
    app = create_app()
    app.state.settings = _make_settings([])
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        resp = await c.get("/api/v1/readers")
    assert resp.status_code == 200
    assert resp.json() == []


async def test_list_readers_503_without_settings():
    """Missing settings → HTTP 503."""
    app = create_app()
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        resp = await c.get("/api/v1/readers")
    assert resp.status_code == 503


# ---------------------------------------------------------------------------
# GET /api/v1/readers/{reader_name}
# ---------------------------------------------------------------------------


async def test_get_reader_returns_details():
    """Known reader returns online=True with details dict."""
    app = create_app()
    app.state.settings = _make_settings([_reader_cfg("reader-1")])
    mock = _mock_client({"firmware": "6.0.0", "state": "idle"})

    with patch("rfid_middleware.api.routes.readers.ReaderClient", return_value=mock):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.get("/api/v1/readers/reader-1")

    assert resp.status_code == 200
    body = resp.json()
    assert body["name"] == "reader-1"
    assert body["online"] is True
    assert body["details"]["firmware"] == "6.0.0"


async def test_get_reader_not_found():
    """Reader not in config → HTTP 404."""
    app = create_app()
    app.state.settings = _make_settings([_reader_cfg("reader-1")])
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        resp = await c.get("/api/v1/readers/does-not-exist")
    assert resp.status_code == 404


async def test_get_reader_unreachable():
    """Reader configured but unreachable → 503 (the client's status_code)."""
    app = create_app()
    app.state.settings = _make_settings([_reader_cfg("reader-1")])
    err = ReaderClientError("Connection refused", status_code=503)
    mock = _mock_client(raises=err)

    with patch("rfid_middleware.api.routes.readers.ReaderClient", return_value=mock):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.get("/api/v1/readers/reader-1")

    assert resp.status_code == 503


# ---------------------------------------------------------------------------
# POST /api/v1/readers/{reader_name}/start
# ---------------------------------------------------------------------------


async def test_start_inventory():
    """POST /start proxies start_inventory and returns result."""
    app = create_app()
    app.state.settings = _make_settings([_reader_cfg("reader-1")])
    mock = _mock_client()

    with patch("rfid_middleware.api.routes.readers.ReaderClient", return_value=mock):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.post("/api/v1/readers/reader-1/start")

    assert resp.status_code == 200
    mock.start_inventory.assert_called_once()


async def test_start_inventory_with_preset():
    """POST /start with preset body passes preset to client."""
    app = create_app()
    app.state.settings = _make_settings([_reader_cfg("reader-1")])
    mock = _mock_client()

    with patch("rfid_middleware.api.routes.readers.ReaderClient", return_value=mock):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.post(
                "/api/v1/readers/reader-1/start",
                json={"preset": "custom_preset"},
            )

    assert resp.status_code == 200
    mock.start_inventory.assert_called_once_with(preset="custom_preset")


# ---------------------------------------------------------------------------
# POST /api/v1/readers/{reader_name}/stop
# ---------------------------------------------------------------------------


async def test_stop_inventory():
    """POST /stop proxies stop_inventory and returns result."""
    app = create_app()
    app.state.settings = _make_settings([_reader_cfg("reader-1")])
    mock = _mock_client()

    with patch("rfid_middleware.api.routes.readers.ReaderClient", return_value=mock):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.post("/api/v1/readers/reader-1/stop")

    assert resp.status_code == 200
    mock.stop_inventory.assert_called_once()


async def test_stop_inventory_client_error():
    """Stop command failing proxies the status code from ReaderClientError."""
    app = create_app()
    app.state.settings = _make_settings([_reader_cfg("reader-1")])
    err = ReaderClientError("Timeout", status_code=504)
    mock = _mock_client(raises=err)

    with patch("rfid_middleware.api.routes.readers.ReaderClient", return_value=mock):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.post("/api/v1/readers/reader-1/stop")

    assert resp.status_code == 504
