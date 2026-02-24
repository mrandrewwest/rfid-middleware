"""Tests for GET /api/v1/system/* endpoints.

All tests are unit tests — database and pipeline components are mocked.
"""

from __future__ import annotations

import time
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from httpx import ASGITransport, AsyncClient

from rfid_middleware.api.app import create_app
from rfid_middleware.config.settings import AppSettings
from rfid_middleware.pipeline.base import PipelineStage, TagReadEvent
from rfid_middleware.pipeline.engine import PipelineEngine


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


class _SimpleStage(PipelineStage):
    """Minimal pipeline stage for introspection tests."""

    def __init__(self, name: str, enabled: bool = True) -> None:
        self.name = name
        self.enabled = enabled

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        return events


def _make_mock_subscriber(connected: bool = True) -> MagicMock:
    sub = MagicMock()
    sub.is_connected = connected
    return sub


def _make_mock_session_factory(db_ok: bool = True) -> MagicMock:
    """Return a mock session factory suitable for _check_database."""
    mock_session = AsyncMock()
    if db_ok:
        mock_session.execute = AsyncMock()
    else:
        mock_session.execute = AsyncMock(side_effect=Exception("DB unavailable"))
    mock_session.__aenter__ = AsyncMock(return_value=mock_session)
    mock_session.__aexit__ = AsyncMock(return_value=None)
    factory = MagicMock()
    factory.return_value = mock_session
    return factory


# ---------------------------------------------------------------------------
# App/client fixture factory
# ---------------------------------------------------------------------------


def _make_app(
    mqtt_connected: bool = True,
    db_ok: bool = True,
    pipeline: PipelineEngine | None = None,
) -> tuple:
    """Build a test app with mocked dependencies; return (app, mock_sf)."""
    _app = create_app()
    _app.state.mqtt_subscriber = _make_mock_subscriber(mqtt_connected)
    _app.state.start_time = time.time() - 30.0  # 30 s uptime

    if pipeline is not None:
        _app.state.pipeline = pipeline

    mock_sf = _make_mock_session_factory(db_ok)
    return _app, mock_sf


async def _get(app, mock_sf, path: str) -> tuple:
    with patch("rfid_middleware.api.routes.system._get_sf", return_value=mock_sf):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.get(path)
    return resp, resp.json() if resp.headers.get("content-type", "").startswith("application/json") else None


# ---------------------------------------------------------------------------
# GET /api/v1/system/status — healthy / degraded / unhealthy
# ---------------------------------------------------------------------------


async def test_status_healthy():
    """All components up → status='healthy'."""
    app, mock_sf = _make_app(mqtt_connected=True, db_ok=True)
    resp, body = await _get(app, mock_sf, "/api/v1/system/status")

    assert resp.status_code == 200
    assert body["status"] == "healthy"
    assert body["mqtt_connected"] is True
    assert body["database_connected"] is True
    assert "uptime_seconds" in body
    assert "version" in body
    assert "pipeline_stages" in body
    assert "buffer_utilization" in body
    assert "active_tags" in body
    assert "tags_per_second" in body


async def test_status_unhealthy_when_db_down():
    """Database unreachable → status='unhealthy'."""
    app, mock_sf = _make_app(mqtt_connected=True, db_ok=False)
    resp, body = await _get(app, mock_sf, "/api/v1/system/status")

    assert resp.status_code == 200
    assert body["status"] == "unhealthy"
    assert body["database_connected"] is False


async def test_status_degraded_when_mqtt_down():
    """MQTT disconnected → status='degraded'."""
    app, mock_sf = _make_app(mqtt_connected=False, db_ok=True)
    resp, body = await _get(app, mock_sf, "/api/v1/system/status")

    assert resp.status_code == 200
    assert body["status"] == "degraded"
    assert body["mqtt_connected"] is False
    assert body["database_connected"] is True


async def test_status_all_fields_present():
    """All expected fields are present in the status response."""
    app, mock_sf = _make_app()
    resp, body = await _get(app, mock_sf, "/api/v1/system/status")
    assert resp.status_code == 200
    required_fields = {
        "status", "uptime_seconds", "mqtt_connected", "database_connected",
        "pipeline_stages", "buffer_utilization", "active_tags",
        "tags_per_second", "version",
    }
    assert required_fields.issubset(set(body.keys()))


# ---------------------------------------------------------------------------
# GET /api/v1/system/pipeline
# ---------------------------------------------------------------------------


async def test_get_pipeline_info_lists_all_stages():
    """Mock pipeline with 4 stages; assert all 4 listed with metadata."""
    stages = [_SimpleStage(f"stage-{i}") for i in range(4)]
    engine = PipelineEngine(stages=stages)
    app, mock_sf = _make_app(pipeline=engine)

    resp, body = await _get(app, mock_sf, "/api/v1/system/pipeline")
    assert resp.status_code == 200
    assert isinstance(body, list)
    assert len(body) == 4
    for item in body:
        assert "name" in item
        assert "type" in item
        assert "enabled" in item
        assert "config" in item
        assert "stats" in item


async def test_get_pipeline_info_503_without_pipeline():
    """No pipeline on app.state → HTTP 503."""
    app, mock_sf = _make_app()
    # Don't set pipeline
    resp, _ = await _get(app, mock_sf, "/api/v1/system/pipeline")
    assert resp.status_code == 503


# ---------------------------------------------------------------------------
# POST /api/v1/system/pipeline/{name}/disable|enable
# ---------------------------------------------------------------------------


async def test_disable_stage():
    """POST /pipeline/{name}/disable sets enabled=False; GET shows it disabled."""
    stage = _SimpleStage("my-stage", enabled=True)
    engine = PipelineEngine(stages=[stage])
    app, mock_sf = _make_app(pipeline=engine)

    transport = ASGITransport(app=app)
    with patch("rfid_middleware.api.routes.system._get_sf", return_value=mock_sf):
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            # Disable
            resp = await c.post("/api/v1/system/pipeline/my-stage/disable")
            assert resp.status_code == 200
            body = resp.json()
            assert body["enabled"] is False
            assert body["name"] == "my-stage"

            # Confirm GET /pipeline also shows it disabled
            resp2 = await c.get("/api/v1/system/pipeline")
            stages_info = resp2.json()
            my_stage = next(s for s in stages_info if s["name"] == "my-stage")
            assert my_stage["enabled"] is False


async def test_enable_stage():
    """POST /pipeline/{name}/enable sets enabled=True."""
    stage = _SimpleStage("my-stage", enabled=False)
    engine = PipelineEngine(stages=[stage])
    app, mock_sf = _make_app(pipeline=engine)

    transport = ASGITransport(app=app)
    with patch("rfid_middleware.api.routes.system._get_sf", return_value=mock_sf):
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.post("/api/v1/system/pipeline/my-stage/enable")
            assert resp.status_code == 200
            body = resp.json()
            assert body["enabled"] is True


async def test_disable_stage_not_found():
    """Disabling a stage that doesn't exist → HTTP 404."""
    engine = PipelineEngine(stages=[])
    app, mock_sf = _make_app(pipeline=engine)

    transport = ASGITransport(app=app)
    with patch("rfid_middleware.api.routes.system._get_sf", return_value=mock_sf):
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.post("/api/v1/system/pipeline/nonexistent/disable")
            assert resp.status_code == 404


async def test_disable_then_enable_stage():
    """Disable then re-enable restores enabled=True."""
    stage = _SimpleStage("toggle-stage", enabled=True)
    engine = PipelineEngine(stages=[stage])
    app, mock_sf = _make_app(pipeline=engine)

    transport = ASGITransport(app=app)
    with patch("rfid_middleware.api.routes.system._get_sf", return_value=mock_sf):
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            await c.post("/api/v1/system/pipeline/toggle-stage/disable")
            resp = await c.post("/api/v1/system/pipeline/toggle-stage/enable")
            assert resp.status_code == 200
            assert resp.json()["enabled"] is True


# ---------------------------------------------------------------------------
# GET /api/v1/system/config
# ---------------------------------------------------------------------------


async def test_get_config_returns_redacted_settings():
    """Config endpoint returns settings with DB password redacted."""
    app, mock_sf = _make_app()
    settings = AppSettings()
    app.state.settings = settings

    resp, body = await _get(app, mock_sf, "/api/v1/system/config")
    assert resp.status_code == 200

    # Database URL must have password stripped
    db_url = body.get("database", {}).get("url", "")
    assert "rfid_dev_password" not in db_url
    assert "***" in db_url


async def test_get_config_503_without_settings():
    """Missing settings → HTTP 503."""
    app, mock_sf = _make_app()
    # settings NOT set on app.state
    resp, _ = await _get(app, mock_sf, "/api/v1/system/config")
    assert resp.status_code == 503


# ---------------------------------------------------------------------------
# GET /api/v1/system/metrics
# ---------------------------------------------------------------------------


async def test_get_metrics_returns_prometheus_text():
    """Metrics endpoint returns Prometheus text format."""
    app, mock_sf = _make_app()
    with patch("rfid_middleware.api.routes.system._get_sf", return_value=mock_sf):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.get("/api/v1/system/metrics")
    assert resp.status_code == 200
    assert "text/plain" in resp.headers.get("content-type", "")
    # Prometheus text format always starts with a comment or metric name
    assert resp.text.startswith("#") or len(resp.text) > 0


# ---------------------------------------------------------------------------
# POST /api/v1/system/retention/run
# ---------------------------------------------------------------------------


async def test_trigger_retention_run():
    """POST /retention/run with mocked manager → {"status": "started"}."""
    mock_retention = MagicMock()
    mock_retention._run_retention = AsyncMock(return_value=None)

    app, mock_sf = _make_app()
    app.state.retention_manager = mock_retention

    with patch("rfid_middleware.api.routes.system._get_sf", return_value=mock_sf):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.post("/api/v1/system/retention/run")

    assert resp.status_code == 200
    assert resp.json()["status"] == "started"


async def test_trigger_retention_503_without_manager():
    """Missing retention manager → HTTP 503."""
    app, mock_sf = _make_app()
    # retention_manager NOT set

    resp, _ = await _get(app, mock_sf, "/api/v1/system/retention/run")
    # GET on a POST endpoint → method not allowed (405), so we must POST
    with patch("rfid_middleware.api.routes.system._get_sf", return_value=mock_sf):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.post("/api/v1/system/retention/run")
    assert resp.status_code == 503
