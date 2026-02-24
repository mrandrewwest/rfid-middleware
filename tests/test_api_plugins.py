"""Unit tests for the plugin management API endpoints.

All tests use mocked registry, engine, and loader — no DB or MQTT required.
"""

from __future__ import annotations

import asyncio
import inspect
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from rfid_middleware.api.app import create_app
from rfid_middleware.api.dependencies import (
    get_pipeline_engine,
    get_plugin_loader,
    get_plugin_registry,
)
from rfid_middleware.pipeline.engine import PipelineEngine, PluginProcessingStats
from rfid_middleware.pipeline.plugins.exceptions import PluginLoadError


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_spec(
    name: str = "my_plugin",
    *,
    file: str | None = "custom_filter.py",
    module: str | None = None,
    class_name: str = "CustomFilter",
    config: dict | None = None,
) -> MagicMock:
    spec = MagicMock()
    spec.name = name
    spec.file = file
    spec.module = module
    spec.class_name = class_name
    spec.config = config or {"threshold": -55.0}
    spec.enabled = True
    spec.type = "plugin"
    return spec


def _make_stage(name: str = "my_plugin", enabled: bool = True) -> MagicMock:
    stage = MagicMock()
    stage.name = name
    stage.enabled = enabled
    stage.start = AsyncMock()
    stage.stop = AsyncMock()
    stage.process = AsyncMock(return_value=[])
    return stage


def _make_plugin_info(
    name: str = "my_plugin",
    *,
    status: str = "active",
    error: str | None = None,
    event_count: int = 42,
    enabled: bool = True,
) -> MagicMock:
    info = MagicMock()
    info.name = name
    info.stage = _make_stage(name, enabled=enabled)
    info.spec = _make_spec(name)
    info.loaded_at = datetime(2025, 6, 1, 12, 0, 0, tzinfo=timezone.utc)
    info.status = status
    info.error = error
    info.event_count = event_count
    return info


def _make_registry(*plugins: Any) -> MagicMock:
    registry = MagicMock()
    plugin_dict = {p.name: p for p in plugins}
    registry.list_plugins.return_value = list(plugins)
    registry.get.side_effect = lambda name: plugin_dict.get(name)
    registry.is_loaded.side_effect = lambda name: name in plugin_dict
    return registry


def _make_engine(plugin_names: set[str] | None = None) -> PipelineEngine:
    engine = PipelineEngine()
    engine._plugin_names = plugin_names or set()
    return engine


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture()
def app():
    return create_app()


@pytest.fixture()
def mock_registry():
    info = _make_plugin_info()
    return _make_registry(info)


@pytest.fixture()
def mock_engine():
    engine = _make_engine({"my_plugin"})
    stage = _make_stage("my_plugin")
    engine.stages = [stage]
    engine._plugin_stats["my_plugin"] = PluginProcessingStats(
        events_processed=1000,
        events_passed=900,
        events_filtered=100,
        errors=2,
        total_process_time_seconds=0.5,
        process_calls=50,
        last_error="ValueError: bad data",
        last_error_at=datetime(2025, 6, 1, 14, 0, 0, tzinfo=timezone.utc),
    )
    return engine


@pytest.fixture()
def mock_loader():
    loader = MagicMock()
    loader.scan_directory.return_value = [
        Path("plugins/custom_filter.py"),
        Path("plugins/rate_limiter.py"),
    ]
    return loader


@pytest_asyncio.fixture()
async def client(app, mock_registry, mock_engine, mock_loader):
    app.dependency_overrides[get_plugin_registry] = lambda: mock_registry
    app.dependency_overrides[get_pipeline_engine] = lambda: mock_engine
    app.dependency_overrides[get_plugin_loader] = lambda: mock_loader
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as c:
        yield c
    app.dependency_overrides.clear()


# ---------------------------------------------------------------------------
# GET /api/v1/plugins
# ---------------------------------------------------------------------------


class TestListPlugins:
    @pytest.mark.asyncio
    async def test_list_plugins_returns_all(self, client, mock_registry):
        resp = await client.get("/api/v1/plugins")
        assert resp.status_code == 200
        data = resp.json()
        assert len(data) == 1
        assert data[0]["name"] == "my_plugin"
        assert data[0]["class_name"] == "CustomFilter"
        assert data[0]["source"] == "file: custom_filter.py"
        assert data[0]["status"] == "active"
        assert data[0]["event_count"] == 42

    @pytest.mark.asyncio
    async def test_list_plugins_empty(self, app):
        registry = _make_registry()
        app.dependency_overrides[get_plugin_registry] = lambda: registry
        app.dependency_overrides[get_pipeline_engine] = lambda: _make_engine()
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            resp = await c.get("/api/v1/plugins")
        assert resp.status_code == 200
        assert resp.json() == []
        app.dependency_overrides.clear()

    @pytest.mark.asyncio
    async def test_list_plugins_module_source(self, app):
        info = _make_plugin_info("mod_plugin")
        info.spec = _make_spec("mod_plugin", file=None, module="my_plugins.custom")
        registry = _make_registry(info)
        app.dependency_overrides[get_plugin_registry] = lambda: registry
        app.dependency_overrides[get_pipeline_engine] = lambda: _make_engine()
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            resp = await c.get("/api/v1/plugins")
        data = resp.json()
        assert data[0]["source"] == "module: my_plugins.custom"
        app.dependency_overrides.clear()


# ---------------------------------------------------------------------------
# GET /api/v1/plugins/{name}
# ---------------------------------------------------------------------------


class TestGetPlugin:
    @pytest.mark.asyncio
    async def test_get_plugin_found(self, client):
        resp = await client.get("/api/v1/plugins/my_plugin")
        assert resp.status_code == 200
        assert resp.json()["name"] == "my_plugin"

    @pytest.mark.asyncio
    async def test_get_plugin_not_found(self, client):
        resp = await client.get("/api/v1/plugins/nonexistent")
        assert resp.status_code == 404


# ---------------------------------------------------------------------------
# GET /api/v1/plugins/{name}/stats
# ---------------------------------------------------------------------------


class TestGetPluginStats:
    @pytest.mark.asyncio
    async def test_get_stats(self, client):
        resp = await client.get("/api/v1/plugins/my_plugin/stats")
        assert resp.status_code == 200
        data = resp.json()
        assert data["events_processed"] == 1000
        assert data["events_passed"] == 900
        assert data["events_filtered"] == 100
        assert data["errors"] == 2
        assert data["avg_process_time_ms"] == 10.0  # 0.5s / 50 calls * 1000
        assert data["last_error"] == "ValueError: bad data"
        assert data["last_error_at"] is not None

    @pytest.mark.asyncio
    async def test_get_stats_not_found(self, client):
        resp = await client.get("/api/v1/plugins/nonexistent/stats")
        assert resp.status_code == 404

    @pytest.mark.asyncio
    async def test_get_stats_no_processing_yet(self, app):
        info = _make_plugin_info("fresh_plugin")
        registry = _make_registry(info)
        engine = _make_engine({"fresh_plugin"})
        engine.stages = [_make_stage("fresh_plugin")]
        # No stats entry — should return zeros
        app.dependency_overrides[get_plugin_registry] = lambda: registry
        app.dependency_overrides[get_pipeline_engine] = lambda: engine
        app.dependency_overrides[get_plugin_loader] = lambda: MagicMock()
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            resp = await c.get("/api/v1/plugins/fresh_plugin/stats")
        assert resp.status_code == 200
        data = resp.json()
        assert data["events_processed"] == 0
        assert data["avg_process_time_ms"] == 0.0
        app.dependency_overrides.clear()


# ---------------------------------------------------------------------------
# POST /api/v1/plugins/{name}/enable
# ---------------------------------------------------------------------------


class TestEnablePlugin:
    @pytest.mark.asyncio
    async def test_enable_disabled_plugin(self, app):
        info = _make_plugin_info("my_plugin", status="disabled", enabled=False)
        registry = _make_registry(info)
        engine = _make_engine({"my_plugin"})
        stage = info.stage
        engine.stages = [stage]
        app.dependency_overrides[get_plugin_registry] = lambda: registry
        app.dependency_overrides[get_pipeline_engine] = lambda: engine
        app.dependency_overrides[get_plugin_loader] = lambda: MagicMock()
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            resp = await c.post("/api/v1/plugins/my_plugin/enable")
        assert resp.status_code == 200
        data = resp.json()
        assert data["status"] == "active"
        assert data["enabled"] is True
        app.dependency_overrides.clear()

    @pytest.mark.asyncio
    async def test_enable_error_plugin_returns_400(self, app):
        info = _make_plugin_info("err_plugin", status="error", error="auto-disabled")
        registry = _make_registry(info)
        engine = _make_engine({"err_plugin"})
        engine.stages = [info.stage]
        app.dependency_overrides[get_plugin_registry] = lambda: registry
        app.dependency_overrides[get_pipeline_engine] = lambda: engine
        app.dependency_overrides[get_plugin_loader] = lambda: MagicMock()
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            resp = await c.post("/api/v1/plugins/err_plugin/enable")
        assert resp.status_code == 400
        assert "reload" in resp.json()["detail"].lower()
        app.dependency_overrides.clear()

    @pytest.mark.asyncio
    async def test_enable_not_found(self, client):
        resp = await client.post("/api/v1/plugins/nonexistent/enable")
        assert resp.status_code == 404


# ---------------------------------------------------------------------------
# POST /api/v1/plugins/{name}/disable
# ---------------------------------------------------------------------------


class TestDisablePlugin:
    @pytest.mark.asyncio
    async def test_disable_active_plugin(self, client, mock_registry):
        resp = await client.post("/api/v1/plugins/my_plugin/disable")
        assert resp.status_code == 200
        data = resp.json()
        assert data["status"] == "disabled"

    @pytest.mark.asyncio
    async def test_disable_not_found(self, client):
        resp = await client.post("/api/v1/plugins/nonexistent/disable")
        assert resp.status_code == 404


# ---------------------------------------------------------------------------
# POST /api/v1/plugins/{name}/reload
# ---------------------------------------------------------------------------


class TestReloadPlugin:
    @pytest.mark.asyncio
    async def test_reload_success(self, app):
        info = _make_plugin_info("my_plugin")
        old_stage = info.stage  # save reference before reload replaces it
        new_stage = _make_stage("my_plugin")
        registry = _make_registry(info)
        engine = _make_engine({"my_plugin"})
        engine.stages = [old_stage]
        engine._plugin_stats["my_plugin"] = PluginProcessingStats(events_processed=100)

        loader = MagicMock()
        loader.load.return_value = new_stage

        app.dependency_overrides[get_plugin_registry] = lambda: registry
        app.dependency_overrides[get_pipeline_engine] = lambda: engine
        app.dependency_overrides[get_plugin_loader] = lambda: loader

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            resp = await c.post("/api/v1/plugins/my_plugin/reload")

        assert resp.status_code == 200
        data = resp.json()
        assert data["status"] == "active"
        assert data["error"] is None
        # Old stage should have been stopped
        old_stage.stop.assert_called_once()
        # New stage should have been started
        new_stage.start.assert_called_once()
        # New stage should now be in the engine
        assert engine.stages[0] is new_stage
        # Engine stats should be reset
        assert engine._plugin_stats["my_plugin"].events_processed == 0
        app.dependency_overrides.clear()

    @pytest.mark.asyncio
    async def test_reload_load_failure_keeps_old(self, app):
        info = _make_plugin_info("my_plugin")
        registry = _make_registry(info)
        engine = _make_engine({"my_plugin"})
        engine.stages = [info.stage]

        loader = MagicMock()
        loader.load.side_effect = RuntimeError("syntax error in plugin")

        app.dependency_overrides[get_plugin_registry] = lambda: registry
        app.dependency_overrides[get_pipeline_engine] = lambda: engine
        app.dependency_overrides[get_plugin_loader] = lambda: loader

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            resp = await c.post("/api/v1/plugins/my_plugin/reload")

        assert resp.status_code == 500
        assert "syntax error" in resp.json()["detail"]
        # Old stage should still be in the engine
        assert engine.stages[0] is info.stage
        app.dependency_overrides.clear()

    @pytest.mark.asyncio
    async def test_reload_not_found(self, client):
        resp = await client.post("/api/v1/plugins/nonexistent/reload")
        assert resp.status_code == 404

    @pytest.mark.asyncio
    async def test_reload_no_loader(self, app):
        info = _make_plugin_info("my_plugin")
        registry = _make_registry(info)
        engine = _make_engine({"my_plugin"})
        engine.stages = [info.stage]

        app.dependency_overrides[get_plugin_registry] = lambda: registry
        app.dependency_overrides[get_pipeline_engine] = lambda: engine
        app.dependency_overrides[get_plugin_loader] = lambda: None

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            resp = await c.post("/api/v1/plugins/my_plugin/reload")
        assert resp.status_code == 503
        app.dependency_overrides.clear()

    @pytest.mark.asyncio
    async def test_reload_start_failure_rolls_back(self, app):
        info = _make_plugin_info("my_plugin")
        new_stage = _make_stage("my_plugin")
        new_stage.start = AsyncMock(side_effect=RuntimeError("bad init"))
        registry = _make_registry(info)
        engine = _make_engine({"my_plugin"})
        engine.stages = [info.stage]
        engine._plugin_stats["my_plugin"] = PluginProcessingStats()

        loader = MagicMock()
        loader.load.return_value = new_stage

        app.dependency_overrides[get_plugin_registry] = lambda: registry
        app.dependency_overrides[get_pipeline_engine] = lambda: engine
        app.dependency_overrides[get_plugin_loader] = lambda: loader

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            resp = await c.post("/api/v1/plugins/my_plugin/reload")

        assert resp.status_code == 500
        assert "Old instance restored" in resp.json()["detail"]
        # Old stage should be back in the engine
        assert engine.stages[0] is info.stage
        app.dependency_overrides.clear()


# ---------------------------------------------------------------------------
# GET /api/v1/plugins/available
# ---------------------------------------------------------------------------


class TestAvailablePlugins:
    @pytest.mark.asyncio
    async def test_available_plugins(self, client, mock_registry, mock_loader):
        resp = await client.get("/api/v1/plugins/available")
        assert resp.status_code == 200
        data = resp.json()
        assert len(data) == 2
        # custom_filter.py is loaded (matches spec.file)
        custom = next(d for d in data if d["file"] == "custom_filter.py")
        assert custom["loaded"] is True
        # rate_limiter.py is not loaded
        rate = next(d for d in data if d["file"] == "rate_limiter.py")
        assert rate["loaded"] is False

    @pytest.mark.asyncio
    async def test_available_no_loader(self, app):
        registry = _make_registry()
        app.dependency_overrides[get_plugin_registry] = lambda: registry
        app.dependency_overrides[get_pipeline_engine] = lambda: _make_engine()
        app.dependency_overrides[get_plugin_loader] = lambda: None
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            resp = await c.get("/api/v1/plugins/available")
        assert resp.status_code == 503
        app.dependency_overrides.clear()


# ---------------------------------------------------------------------------
# POST /api/v1/plugins/validate
# ---------------------------------------------------------------------------


class TestValidatePlugin:
    @pytest.mark.asyncio
    async def test_validate_invalid_spec_both_file_and_module(self, client):
        resp = await client.post(
            "/api/v1/plugins/validate",
            json={
                "name": "bad",
                "class_name": "Foo",
                "file": "foo.py",
                "module": "foo.bar",
            },
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["valid"] is False
        assert len(data["errors"]) > 0

    @pytest.mark.asyncio
    async def test_validate_no_loader(self, app):
        registry = _make_registry()
        app.dependency_overrides[get_plugin_registry] = lambda: registry
        app.dependency_overrides[get_pipeline_engine] = lambda: _make_engine()
        app.dependency_overrides[get_plugin_loader] = lambda: None
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            resp = await c.post(
                "/api/v1/plugins/validate",
                json={"name": "x", "class_name": "X", "file": "x.py"},
            )
        assert resp.status_code == 503
        app.dependency_overrides.clear()

    @pytest.mark.asyncio
    async def test_validate_module_not_found(self, app):
        loader = MagicMock()
        from rfid_middleware.pipeline.plugins.exceptions import PluginLoadError

        loader._load_from_module.side_effect = PluginLoadError(
            "test", "could not import module"
        )
        registry = _make_registry()
        app.dependency_overrides[get_plugin_registry] = lambda: registry
        app.dependency_overrides[get_pipeline_engine] = lambda: _make_engine()
        app.dependency_overrides[get_plugin_loader] = lambda: loader
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            resp = await c.post(
                "/api/v1/plugins/validate",
                json={"name": "x", "class_name": "X", "module": "nonexistent.module"},
            )
        data = resp.json()
        assert data["valid"] is False
        assert len(data["errors"]) > 0
        app.dependency_overrides.clear()

    @pytest.mark.asyncio
    async def test_validate_no_source_fields(self, client):
        resp = await client.post(
            "/api/v1/plugins/validate",
            json={"name": "x", "class_name": "X"},
        )
        data = resp.json()
        assert data["valid"] is False
        assert len(data["errors"]) > 0


# ---------------------------------------------------------------------------
# Engine instrumentation (PluginProcessingStats)
# ---------------------------------------------------------------------------


class TestPluginProcessingStats:
    def test_default_stats(self):
        stats = PluginProcessingStats()
        assert stats.events_processed == 0
        assert stats.events_passed == 0
        assert stats.events_filtered == 0
        assert stats.errors == 0
        assert stats.total_process_time_seconds == 0.0
        assert stats.process_calls == 0
        assert stats.last_error is None
        assert stats.last_error_at is None

    def test_get_plugin_stats_none_when_missing(self):
        engine = PipelineEngine()
        assert engine.get_plugin_stats("nonexistent") is None

    def test_get_plugin_stats_returns_entry(self):
        engine = PipelineEngine()
        engine._plugin_stats["my_plugin"] = PluginProcessingStats(events_processed=50)
        stats = engine.get_plugin_stats("my_plugin")
        assert stats is not None
        assert stats.events_processed == 50

    def test_replace_plugin_stage(self):
        old = _make_stage("my_plugin")
        new = _make_stage("my_plugin")
        engine = PipelineEngine(stages=[old])
        assert engine.replace_plugin_stage("my_plugin", new)
        assert engine.stages[0] is new

    def test_replace_plugin_stage_not_found(self):
        engine = PipelineEngine()
        assert not engine.replace_plugin_stage("missing", _make_stage())

    def test_register_plugin_stage_creates_stats(self):
        engine = PipelineEngine()
        stage = _make_stage("new_plugin")
        engine.register_plugin_stage(stage)
        assert "new_plugin" in engine._plugin_stats


# ---------------------------------------------------------------------------
# GET /api/v1/plugins — multiple plugins
# ---------------------------------------------------------------------------


class TestListPluginsMultiple:
    @pytest.mark.asyncio
    async def test_list_two_plugins(self, app):
        info_a = _make_plugin_info("plugin_alpha", event_count=100)
        info_b = _make_plugin_info("plugin_beta", event_count=200)
        registry = _make_registry(info_a, info_b)
        engine = _make_engine({"plugin_alpha", "plugin_beta"})
        engine.stages = [info_a.stage, info_b.stage]
        app.dependency_overrides[get_plugin_registry] = lambda: registry
        app.dependency_overrides[get_pipeline_engine] = lambda: engine
        app.dependency_overrides[get_plugin_loader] = lambda: MagicMock()
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            resp = await c.get("/api/v1/plugins")
        assert resp.status_code == 200
        data = resp.json()
        assert len(data) == 2
        names = {d["name"] for d in data}
        assert names == {"plugin_alpha", "plugin_beta"}
        app.dependency_overrides.clear()

    @pytest.mark.asyncio
    async def test_list_includes_correct_metadata(self, app):
        info = _make_plugin_info("test_p", status="active", event_count=77)
        info.spec = _make_spec(
            "test_p", file="my_filter.py", class_name="MyFilter",
            config={"a": 1},
        )
        registry = _make_registry(info)
        app.dependency_overrides[get_plugin_registry] = lambda: registry
        app.dependency_overrides[get_pipeline_engine] = lambda: _make_engine()
        app.dependency_overrides[get_plugin_loader] = lambda: MagicMock()
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            resp = await c.get("/api/v1/plugins")
        data = resp.json()
        assert len(data) == 1
        p = data[0]
        assert p["name"] == "test_p"
        assert p["class_name"] == "MyFilter"
        assert p["source"] == "file: my_filter.py"
        assert p["config"] == {"a": 1}
        assert p["event_count"] == 77
        app.dependency_overrides.clear()


# ---------------------------------------------------------------------------
# GET /api/v1/plugins/{name}/stats — with real engine processing
# ---------------------------------------------------------------------------


class TestGetPluginStatsFromEngine:
    @pytest.mark.asyncio
    async def test_stats_reflect_processing(self, app):
        """Stats correctly reflect events processed by the engine."""
        info = _make_plugin_info("counted_plugin")
        registry = _make_registry(info)
        engine = _make_engine({"counted_plugin"})
        engine.stages = [info.stage]
        engine._plugin_stats["counted_plugin"] = PluginProcessingStats(
            events_processed=500,
            events_passed=450,
            events_filtered=50,
            errors=1,
            total_process_time_seconds=2.5,
            process_calls=100,
            last_error="TypeError: bad",
            last_error_at=datetime(2025, 7, 1, tzinfo=timezone.utc),
        )
        app.dependency_overrides[get_plugin_registry] = lambda: registry
        app.dependency_overrides[get_pipeline_engine] = lambda: engine
        app.dependency_overrides[get_plugin_loader] = lambda: MagicMock()
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            resp = await c.get("/api/v1/plugins/counted_plugin/stats")
        assert resp.status_code == 200
        data = resp.json()
        assert data["events_processed"] == 500
        assert data["events_passed"] == 450
        assert data["events_filtered"] == 50
        assert data["errors"] == 1
        assert data["avg_process_time_ms"] == 25.0  # 2.5s / 100 calls * 1000
        assert data["last_error"] == "TypeError: bad"
        app.dependency_overrides.clear()


# ---------------------------------------------------------------------------
# POST /api/v1/plugins/{name}/disable → verify with subsequent GET
# ---------------------------------------------------------------------------


class TestDisableAndVerify:
    @pytest.mark.asyncio
    async def test_disable_then_get_shows_disabled(self, app):
        """After disabling, GET returns disabled status."""
        info = _make_plugin_info("p", status="active")
        registry = _make_registry(info)
        engine = _make_engine({"p"})
        engine.stages = [info.stage]
        app.dependency_overrides[get_plugin_registry] = lambda: registry
        app.dependency_overrides[get_pipeline_engine] = lambda: engine
        app.dependency_overrides[get_plugin_loader] = lambda: MagicMock()
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            # Disable
            resp = await c.post("/api/v1/plugins/p/disable")
            assert resp.status_code == 200
            assert resp.json()["status"] == "disabled"

            # Verify with GET
            resp = await c.get("/api/v1/plugins/p")
            assert resp.status_code == 200
            assert resp.json()["status"] == "disabled"
        app.dependency_overrides.clear()


# ---------------------------------------------------------------------------
# POST /api/v1/plugins/{name}/enable → verify with subsequent GET
# ---------------------------------------------------------------------------


class TestEnableAndVerify:
    @pytest.mark.asyncio
    async def test_enable_then_get_shows_active(self, app):
        """After enabling, GET returns active status."""
        info = _make_plugin_info("p", status="disabled", enabled=False)
        registry = _make_registry(info)
        engine = _make_engine({"p"})
        engine.stages = [info.stage]
        app.dependency_overrides[get_plugin_registry] = lambda: registry
        app.dependency_overrides[get_pipeline_engine] = lambda: engine
        app.dependency_overrides[get_plugin_loader] = lambda: MagicMock()
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            # Enable
            resp = await c.post("/api/v1/plugins/p/enable")
            assert resp.status_code == 200
            assert resp.json()["status"] == "active"

            # Verify with GET
            resp = await c.get("/api/v1/plugins/p")
            assert resp.status_code == 200
            assert resp.json()["status"] == "active"
        app.dependency_overrides.clear()


# ---------------------------------------------------------------------------
# GET /api/v1/plugins/available — 3 files, 1 loaded
# ---------------------------------------------------------------------------


class TestAvailablePluginsDetailed:
    @pytest.mark.asyncio
    async def test_available_shows_unloaded_files(self, app):
        """With 3 files in dir and 1 loaded, available shows 2 as unloaded."""
        info = _make_plugin_info("my_plugin")
        info.spec = _make_spec("my_plugin", file="custom_filter.py")
        registry = _make_registry(info)

        loader = MagicMock()
        loader.scan_directory.return_value = [
            Path("plugins/custom_filter.py"),
            Path("plugins/rate_limiter.py"),
            Path("plugins/tag_counter.py"),
        ]

        app.dependency_overrides[get_plugin_registry] = lambda: registry
        app.dependency_overrides[get_pipeline_engine] = lambda: _make_engine()
        app.dependency_overrides[get_plugin_loader] = lambda: loader

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            resp = await c.get("/api/v1/plugins/available")
        assert resp.status_code == 200
        data = resp.json()
        assert len(data) == 3
        loaded_files = [d for d in data if d["loaded"] is True]
        unloaded_files = [d for d in data if d["loaded"] is False]
        assert len(loaded_files) == 1
        assert loaded_files[0]["file"] == "custom_filter.py"
        assert len(unloaded_files) == 2
        unloaded_names = {d["file"] for d in unloaded_files}
        assert unloaded_names == {"rate_limiter.py", "tag_counter.py"}
        app.dependency_overrides.clear()


# ---------------------------------------------------------------------------
# POST /api/v1/plugins/validate — valid plugin spec
# ---------------------------------------------------------------------------


class TestValidatePluginValid:
    @pytest.mark.asyncio
    async def test_validate_valid_plugin(self, app):
        """Validate returns valid: true for a correct plugin spec."""
        from rfid_middleware.pipeline.plugin_base import PluginStage
        from rfid_middleware.pipeline.base import TagReadEvent

        # Build a real class that passes all validation checks
        class MyPlugin(PluginStage):
            async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
                return events

        # Create a loader mock that returns a module containing MyPlugin
        loader = MagicMock()
        mock_module = MagicMock()
        # Use a real class on the module so inspect.getmembers works correctly
        mock_module.MyPlugin = MyPlugin
        # Make getattr return the real class
        type(mock_module).__getattr__ = lambda self, name: MyPlugin if name == "MyPlugin" else MagicMock()
        loader._load_from_file.return_value = mock_module
        loader._validate_class.return_value = None  # no error raised

        registry = _make_registry()
        app.dependency_overrides[get_plugin_registry] = lambda: registry
        app.dependency_overrides[get_pipeline_engine] = lambda: _make_engine()
        app.dependency_overrides[get_plugin_loader] = lambda: loader

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            resp = await c.post(
                "/api/v1/plugins/validate",
                json={
                    "name": "my_plugin",
                    "class_name": "MyPlugin",
                    "file": "my_plugin.py",
                },
            )
        data = resp.json()
        assert data["valid"] is True
        assert data["errors"] == []
        assert data["class_name"] == "MyPlugin"
        app.dependency_overrides.clear()

    @pytest.mark.asyncio
    async def test_validate_broken_file(self, app):
        """Validate returns valid: false with specific errors for broken plugin."""
        loader = MagicMock()
        loader._load_from_file.side_effect = PluginLoadError(
            "test", "error executing plugin file: SyntaxError"
        )

        registry = _make_registry()
        app.dependency_overrides[get_plugin_registry] = lambda: registry
        app.dependency_overrides[get_pipeline_engine] = lambda: _make_engine()
        app.dependency_overrides[get_plugin_loader] = lambda: loader

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            resp = await c.post(
                "/api/v1/plugins/validate",
                json={
                    "name": "broken",
                    "class_name": "BrokenPlugin",
                    "file": "broken.py",
                },
            )
        data = resp.json()
        assert data["valid"] is False
        assert len(data["errors"]) > 0
        assert "SyntaxError" in data["errors"][0]
        app.dependency_overrides.clear()


# ---------------------------------------------------------------------------
# POST /api/v1/plugins/{name}/reload — event_count resets
# ---------------------------------------------------------------------------


class TestReloadResetsEventCount:
    @pytest.mark.asyncio
    async def test_reload_resets_event_count(self, app):
        """After reload, event_count in registry resets to 0."""
        info = _make_plugin_info("p", event_count=500)
        new_stage = _make_stage("p")
        registry = _make_registry(info)
        engine = _make_engine({"p"})
        engine.stages = [info.stage]
        engine._plugin_stats["p"] = PluginProcessingStats(events_processed=500)

        loader = MagicMock()
        loader.load.return_value = new_stage

        app.dependency_overrides[get_plugin_registry] = lambda: registry
        app.dependency_overrides[get_pipeline_engine] = lambda: engine
        app.dependency_overrides[get_plugin_loader] = lambda: loader

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            resp = await c.post("/api/v1/plugins/p/reload")
        assert resp.status_code == 200
        data = resp.json()
        assert data["event_count"] == 0
        # Engine stats should also be reset
        assert engine._plugin_stats["p"].events_processed == 0
        app.dependency_overrides.clear()
