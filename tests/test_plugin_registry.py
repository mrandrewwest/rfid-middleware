"""Tests for the plugin registry — register, lookup, unregister, and event tracking."""

from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest

from rfid_middleware.pipeline.plugins.registry import PluginInfo, PluginRegistry
from rfid_middleware.pipeline.plugins.spec import PluginSpec


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_mock_stage(name: str = "test_plugin") -> MagicMock:
    stage = MagicMock()
    stage.name = name
    stage.enabled = True
    return stage


def _make_spec(
    name: str = "test_plugin",
    *,
    file: str = "test.py",
    class_name: str = "TestPlugin",
) -> PluginSpec:
    return PluginSpec(
        name=name,
        type="plugin",
        file=file,
        class_name=class_name,
    )


# ===========================================================================
# PluginRegistry tests
# ===========================================================================


class TestPluginRegistryRegisterAndList:
    def test_register_and_list(self):
        registry = PluginRegistry()
        stage_a = _make_mock_stage("alpha")
        stage_b = _make_mock_stage("beta")
        stage_c = _make_mock_stage("gamma")

        registry.register("alpha", stage_a, _make_spec("alpha"))
        registry.register("beta", stage_b, _make_spec("beta"))
        registry.register("gamma", stage_c, _make_spec("gamma"))

        plugins = registry.list_plugins()
        assert len(plugins) == 3
        names = {p.name for p in plugins}
        assert names == {"alpha", "beta", "gamma"}

    def test_list_empty_registry(self):
        registry = PluginRegistry()
        assert registry.list_plugins() == []


class TestPluginRegistryGetByName:
    def test_get_registered_plugin(self):
        registry = PluginRegistry()
        stage = _make_mock_stage("my_plugin")
        spec = _make_spec("my_plugin")
        registry.register("my_plugin", stage, spec)

        info = registry.get("my_plugin")
        assert info is not None
        assert info.name == "my_plugin"
        assert info.stage is stage
        assert info.spec is spec
        assert info.status == "active"

    def test_get_unknown_plugin_returns_none(self):
        registry = PluginRegistry()
        assert registry.get("nonexistent") is None


class TestPluginRegistryUnregister:
    def test_unregister_removes_plugin(self):
        registry = PluginRegistry()
        stage = _make_mock_stage("my_plugin")
        registry.register("my_plugin", stage, _make_spec("my_plugin"))

        assert registry.is_loaded("my_plugin") is True
        registry.unregister("my_plugin")
        assert registry.is_loaded("my_plugin") is False
        assert registry.get("my_plugin") is None

    def test_unregister_nonexistent_is_noop(self):
        registry = PluginRegistry()
        # Should not raise
        registry.unregister("nonexistent")
        assert registry.list_plugins() == []


class TestPluginRegistryIsLoaded:
    def test_is_loaded_true(self):
        registry = PluginRegistry()
        registry.register("p", _make_mock_stage("p"), _make_spec("p"))
        assert registry.is_loaded("p") is True

    def test_is_loaded_false(self):
        registry = PluginRegistry()
        assert registry.is_loaded("p") is False


class TestPluginRegistryDuplicateName:
    def test_duplicate_name_overwrites(self):
        """Registering with the same name overwrites the previous entry."""
        registry = PluginRegistry()
        stage1 = _make_mock_stage("dupe")
        stage2 = _make_mock_stage("dupe")

        registry.register("dupe", stage1, _make_spec("dupe"))
        registry.register("dupe", stage2, _make_spec("dupe"))

        assert len(registry.list_plugins()) == 1
        info = registry.get("dupe")
        assert info is not None
        assert info.stage is stage2


class TestPluginRegistryEventCount:
    def test_increment_event_count(self):
        registry = PluginRegistry()
        registry.register("p", _make_mock_stage("p"), _make_spec("p"))

        registry.increment_event_count("p", 10)
        registry.increment_event_count("p", 5)

        info = registry.get("p")
        assert info is not None
        assert info.event_count == 15

    def test_increment_default_count_is_one(self):
        registry = PluginRegistry()
        registry.register("p", _make_mock_stage("p"), _make_spec("p"))

        registry.increment_event_count("p")
        assert registry.get("p").event_count == 1  # type: ignore[union-attr]

    def test_increment_nonexistent_is_noop(self):
        registry = PluginRegistry()
        # Should not raise
        registry.increment_event_count("nonexistent", 100)


class TestPluginRegistryStatus:
    def test_register_with_active_status(self):
        registry = PluginRegistry()
        registry.register(
            "p", _make_mock_stage("p"), _make_spec("p"), status="active"
        )
        info = registry.get("p")
        assert info is not None
        assert info.status == "active"
        assert info.error is None

    def test_register_with_error_status(self):
        registry = PluginRegistry()
        registry.register(
            "p",
            _make_mock_stage("p"),
            _make_spec("p"),
            status="error",
            error="load failed",
        )
        info = registry.get("p")
        assert info is not None
        assert info.status == "error"
        assert info.error == "load failed"

    def test_register_with_disabled_status(self):
        registry = PluginRegistry()
        registry.register(
            "p", _make_mock_stage("p"), _make_spec("p"), status="disabled"
        )
        info = registry.get("p")
        assert info is not None
        assert info.status == "disabled"


class TestPluginInfo:
    def test_plugin_info_loaded_at(self):
        registry = PluginRegistry()
        before = datetime.now(timezone.utc)
        registry.register("p", _make_mock_stage("p"), _make_spec("p"))
        after = datetime.now(timezone.utc)

        info = registry.get("p")
        assert info is not None
        assert before <= info.loaded_at <= after

    def test_plugin_info_default_event_count(self):
        registry = PluginRegistry()
        registry.register("p", _make_mock_stage("p"), _make_spec("p"))
        info = registry.get("p")
        assert info is not None
        assert info.event_count == 0
