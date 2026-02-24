"""Tests for plugin integration with the pipeline engine.

Covers: plugin in a pipeline, filtering, mutation, ordering, error handling
(auto-disable), disable/enable at runtime, and hot-reload.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from rfid_middleware.pipeline.base import PipelineStage, TagReadEvent
from rfid_middleware.pipeline.engine import (
    PipelineEngine,
    PluginErrorPolicy,
    PluginProcessingStats,
)
from rfid_middleware.pipeline.plugin_base import PluginStage
from rfid_middleware.pipeline.plugins.loader import PluginLoader
from rfid_middleware.pipeline.plugins.registry import PluginRegistry
from rfid_middleware.pipeline.plugins.spec import PluginSpec
from tests.conftest import CollectingStage
from tests.helpers import make_event


# ---------------------------------------------------------------------------
# Concrete plugin subclasses for testing (in-process, no file loading needed)
# ---------------------------------------------------------------------------


class PassThroughPlugin(PluginStage):
    """Plugin that passes all events through unchanged."""

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        return events


class RssiFilterPlugin(PluginStage):
    """Plugin that drops events with RSSI below threshold."""

    def __init__(self, config: dict[str, Any], context: Any) -> None:
        super().__init__(config, context)
        self._threshold: float = config.get("threshold", -50.0)

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        return [e for e in events if e.rssi >= self._threshold]


class UppercaseEpcPlugin(PluginStage):
    """Plugin that uppercases every EPC."""

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        for e in events:
            e.epc = e.epc.upper()
        return events


class MarkerPlugin(PluginStage):
    """Plugin that sets zone field as a marker."""

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        for e in events:
            e.zone = "marker_set"
        return events


class MarkerCheckerPlugin(PluginStage):
    """Plugin that records whether the marker was set."""
    marker_seen: bool = False

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        for e in events:
            if e.zone == "marker_set":
                self.__class__.marker_seen = True
        return events


class ErrorPlugin(PluginStage):
    """Plugin that always raises RuntimeError."""

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        raise RuntimeError("intentional plugin failure")


# ---------------------------------------------------------------------------
# Helper: create a mock PluginContext
# ---------------------------------------------------------------------------


def _make_context() -> MagicMock:
    ctx = MagicMock()
    ctx.logger = MagicMock()
    ctx.logger.bind.return_value = ctx.logger
    ctx.get_enrichment.return_value = None
    ctx.resolve_zone.return_value = None
    return ctx


def _make_plugin(
    cls: type[PluginStage],
    name: str,
    config: dict[str, Any] | None = None,
) -> PluginStage:
    """Instantiate a plugin with a mock context and assign a name."""
    ctx = _make_context()
    stage = cls(config=config or {}, context=ctx)
    stage.name = name
    return stage


# ===========================================================================
# Plugin in pipeline
# ===========================================================================


class TestPluginInPipeline:
    @pytest.mark.asyncio
    async def test_plugin_processes_events(self):
        """A plugin registered in the pipeline processes all events."""
        plugin = _make_plugin(PassThroughPlugin, "pass_through")
        collector = CollectingStage()
        collector.name = "collector"

        engine = PipelineEngine(stages=[plugin, collector])
        engine._plugin_names.add("pass_through")

        events = [make_event(epc=f"EPC{i}") for i in range(5)]
        result = await engine.process(events)

        assert len(collector.events) == 5
        assert len(result) == 5


class TestPluginFiltersEvents:
    @pytest.mark.asyncio
    async def test_rssi_filter_drops_low_rssi(self):
        """Plugin that filters events based on RSSI threshold."""
        plugin = _make_plugin(
            RssiFilterPlugin, "rssi_filter", config={"threshold": -50.0}
        )
        collector = CollectingStage()
        collector.name = "collector"

        engine = PipelineEngine(stages=[plugin, collector])
        engine._plugin_names.add("rssi_filter")

        events = [
            make_event(rssi=-30.0),  # passes
            make_event(rssi=-40.0),  # passes
            make_event(rssi=-50.0),  # passes (inclusive)
            make_event(rssi=-60.0),  # dropped
            make_event(rssi=-70.0),  # dropped
            make_event(rssi=-45.0),  # passes
            make_event(rssi=-55.0),  # dropped
            make_event(rssi=-20.0),  # passes
            make_event(rssi=-80.0),  # dropped
            make_event(rssi=-50.0),  # passes (inclusive)
        ]
        result = await engine.process(events)

        assert len(result) == 6
        assert len(collector.events) == 6
        for e in collector.events:
            assert e.rssi >= -50.0


class TestPluginMutatesEvents:
    @pytest.mark.asyncio
    async def test_uppercase_epc_mutation(self):
        """Plugin that mutates events is seen by downstream stages."""
        plugin = _make_plugin(UppercaseEpcPlugin, "uppercase")
        collector = CollectingStage()
        collector.name = "collector"

        engine = PipelineEngine(stages=[plugin, collector])
        engine._plugin_names.add("uppercase")

        events = [make_event(epc="abc123def")]
        await engine.process(events)

        assert len(collector.events) == 1
        assert collector.events[0].epc == "ABC123DEF"


class TestPluginOrderingRespected:
    @pytest.mark.asyncio
    async def test_marker_ordering(self):
        """Second plugin sees changes made by first plugin."""
        # Reset class state
        MarkerCheckerPlugin.marker_seen = False

        marker = _make_plugin(MarkerPlugin, "marker")
        checker = _make_plugin(MarkerCheckerPlugin, "checker")

        engine = PipelineEngine(stages=[marker, checker])
        engine._plugin_names.update({"marker", "checker"})

        events = [make_event()]
        await engine.process(events)

        assert MarkerCheckerPlugin.marker_seen is True


class TestPluginErrorHandling:
    @pytest.mark.asyncio
    async def test_auto_disable_after_max_errors(self):
        """Plugin is auto-disabled after max_consecutive_errors."""
        plugin = _make_plugin(ErrorPlugin, "error_plugin")
        collector = CollectingStage()
        collector.name = "collector"

        registry = PluginRegistry()
        spec = PluginSpec(
            name="error_plugin",
            type="plugin",
            file="error.py",
            class_name="ErrorPlugin",
        )
        registry.register("error_plugin", plugin, spec)

        engine = PipelineEngine(stages=[plugin, collector])
        engine._plugin_names.add("error_plugin")
        engine._plugin_registry = registry
        engine._error_policy = PluginErrorPolicy(
            max_consecutive_errors=3, disable_on_error=True
        )

        # Process 3 batches to trigger auto-disable (max_consecutive_errors=3)
        for _ in range(3):
            await engine.process([make_event()])

        # Plugin should now be disabled
        assert plugin.enabled is False
        info = registry.get("error_plugin")
        assert info is not None
        assert info.status == "error"

        # Events now pass through the disabled plugin to the collector
        collector.events.clear()
        await engine.process([make_event(), make_event()])
        assert len(collector.events) == 2

    @pytest.mark.asyncio
    async def test_events_pass_through_on_error(self):
        """When a plugin raises, events pass through unchanged."""
        plugin = _make_plugin(ErrorPlugin, "error_plugin")
        collector = CollectingStage()
        collector.name = "collector"

        engine = PipelineEngine(stages=[plugin, collector])
        engine._plugin_names.add("error_plugin")
        engine._error_policy = PluginErrorPolicy(
            max_consecutive_errors=100, disable_on_error=False
        )

        events = [make_event(epc="TEST1"), make_event(epc="TEST2")]
        result = await engine.process(events)

        # Events should pass through despite the error
        assert len(result) == 2
        assert len(collector.events) == 2

    @pytest.mark.asyncio
    async def test_consecutive_errors_reset_on_success(self):
        """Consecutive error counter resets after a successful process()."""
        call_count = 0

        class SometimesErrorPlugin(PluginStage):
            async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
                nonlocal call_count
                call_count += 1
                if call_count <= 2:
                    raise RuntimeError("fail")
                return events

        plugin = _make_plugin(SometimesErrorPlugin, "sometimes_error")
        engine = PipelineEngine(stages=[plugin])
        engine._plugin_names.add("sometimes_error")
        engine._error_policy = PluginErrorPolicy(
            max_consecutive_errors=5, disable_on_error=True
        )

        # First 2 calls fail
        await engine.process([make_event()])
        await engine.process([make_event()])
        assert engine._consecutive_errors.get("sometimes_error", 0) == 2

        # Third call succeeds, counter resets
        await engine.process([make_event()])
        assert engine._consecutive_errors.get("sometimes_error", 0) == 0
        assert plugin.enabled is True

    @pytest.mark.asyncio
    async def test_plugin_stats_track_errors(self):
        """PluginProcessingStats records error details."""
        plugin = _make_plugin(ErrorPlugin, "error_plugin")
        engine = PipelineEngine(stages=[plugin])
        engine._plugin_names.add("error_plugin")
        engine._plugin_stats["error_plugin"] = PluginProcessingStats()

        await engine.process([make_event()])

        stats = engine.get_plugin_stats("error_plugin")
        assert stats is not None
        assert stats.errors == 1
        assert stats.last_error is not None
        assert "RuntimeError" in stats.last_error
        assert stats.last_error_at is not None


class TestPluginDisableEnableRuntime:
    @pytest.mark.asyncio
    async def test_disable_skips_plugin(self):
        """Disabled plugin is skipped during processing."""
        plugin = _make_plugin(RssiFilterPlugin, "rssi_filter", config={"threshold": 0.0})
        collector = CollectingStage()
        collector.name = "collector"

        engine = PipelineEngine(stages=[plugin, collector])
        engine._plugin_names.add("rssi_filter")

        # Disable the plugin
        engine.disable_stage("rssi_filter")
        assert plugin.enabled is False

        # All events pass through even though the filter would normally drop them
        events = [make_event(rssi=-100.0)]
        await engine.process(events)
        assert len(collector.events) == 1

    @pytest.mark.asyncio
    async def test_enable_reactivates_plugin(self):
        """Re-enabling a disabled plugin makes it process events again."""
        plugin = _make_plugin(RssiFilterPlugin, "rssi_filter", config={"threshold": -50.0})
        collector = CollectingStage()
        collector.name = "collector"

        engine = PipelineEngine(stages=[plugin, collector])
        engine._plugin_names.add("rssi_filter")

        # Disable then re-enable
        engine.disable_stage("rssi_filter")
        engine.enable_stage("rssi_filter")
        assert plugin.enabled is True

        # Filter should now be active: drop RSSI < -50
        events = [make_event(rssi=-100.0), make_event(rssi=-30.0)]
        await engine.process(events)
        assert len(collector.events) == 1
        assert collector.events[0].rssi == -30.0


class TestPluginHotReload:
    @pytest.mark.asyncio
    async def test_hot_reload_changes_behavior(self, tmp_path):
        """Replacing a plugin stage at runtime changes pipeline behavior."""
        ctx = _make_context()

        # Start with a pass-through plugin
        old_plugin = PassThroughPlugin(config={}, context=ctx)
        old_plugin.name = "my_plugin"

        collector = CollectingStage()
        collector.name = "collector"

        engine = PipelineEngine(stages=[old_plugin, collector])
        engine._plugin_names.add("my_plugin")

        # Process events — all pass through
        events = [make_event(rssi=-100.0), make_event(rssi=-30.0)]
        await engine.process(events)
        assert len(collector.events) == 2

        # Now replace with a filtering plugin
        new_plugin = RssiFilterPlugin(config={"threshold": -50.0}, context=ctx)
        new_plugin.name = "my_plugin"

        await old_plugin.stop()
        replaced = engine.replace_plugin_stage("my_plugin", new_plugin)
        assert replaced is True
        await new_plugin.start()

        # Process more events — only high RSSI passes
        collector.events.clear()
        events = [make_event(rssi=-100.0), make_event(rssi=-30.0)]
        await engine.process(events)
        assert len(collector.events) == 1
        assert collector.events[0].rssi == -30.0

    @pytest.mark.asyncio
    async def test_hot_reload_via_loader(self, tmp_path):
        """Hot-reload via the plugin loader picks up file changes."""
        ctx = _make_context()
        plugin_dir = tmp_path / "plugins"
        plugin_dir.mkdir()
        loader = PluginLoader(plugin_directory=plugin_dir, context=ctx)

        # Write initial pass-through version
        pass_through_src = '''\
from rfid_middleware.pipeline.plugin_base import PluginStage
from rfid_middleware.pipeline.base import TagReadEvent
from typing import Any

class ReloadablePlugin(PluginStage):
    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        return events
'''
        (plugin_dir / "reloadable.py").write_text(pass_through_src, encoding="utf-8")

        spec = PluginSpec(
            name="reloadable",
            type="plugin",
            file="reloadable.py",
            class_name="ReloadablePlugin",
        )

        # Load the initial version
        old_stage = loader.load(spec)
        old_stage.name = "reloadable"

        collector = CollectingStage()
        collector.name = "collector"
        engine = PipelineEngine(stages=[old_stage, collector])
        engine._plugin_names.add("reloadable")

        # All events pass through
        events = [make_event(rssi=-100.0), make_event(rssi=-30.0)]
        await engine.process(events)
        assert len(collector.events) == 2

        # Rewrite the plugin to filter RSSI < -50
        filtering_src = '''\
from rfid_middleware.pipeline.plugin_base import PluginStage
from rfid_middleware.pipeline.base import TagReadEvent
from typing import Any

class ReloadablePlugin(PluginStage):
    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        return [e for e in events if e.rssi >= -50.0]
'''
        (plugin_dir / "reloadable.py").write_text(filtering_src, encoding="utf-8")

        # Invalidate the cached module so importlib picks up changes
        import sys
        module_name = "rfid_plugin_reloadable"
        sys.modules.pop(module_name, None)

        # Reload
        new_stage = loader.load(spec)
        new_stage.name = "reloadable"

        await old_stage.stop()
        engine.replace_plugin_stage("reloadable", new_stage)
        await new_stage.start()

        # Now the filtering behavior should be active
        collector.events.clear()
        events = [make_event(rssi=-100.0), make_event(rssi=-30.0)]
        await engine.process(events)
        assert len(collector.events) == 1
        assert collector.events[0].rssi == -30.0


# ===========================================================================
# Engine lifecycle with plugins
# ===========================================================================


class TestEngineLifecycle:
    @pytest.mark.asyncio
    async def test_start_calls_plugin_start(self):
        plugin = _make_plugin(PassThroughPlugin, "p")
        engine = PipelineEngine(stages=[plugin])
        engine._plugin_names.add("p")

        await engine.start()
        # PassThroughPlugin.start() is a no-op, but should not raise

    @pytest.mark.asyncio
    async def test_stop_calls_plugin_stop(self):
        plugin = _make_plugin(PassThroughPlugin, "p")
        engine = PipelineEngine(stages=[plugin])
        engine._plugin_names.add("p")

        await engine.start()
        await engine.stop()
        # PassThroughPlugin.stop() is a no-op, but should not raise

    @pytest.mark.asyncio
    async def test_plugin_start_failure_disables_stage(self):
        """Plugin start() failure is non-fatal — stage is disabled."""

        class BadStartPlugin(PluginStage):
            async def start(self) -> None:
                raise RuntimeError("start failed")

            async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
                return events

        ctx = _make_context()
        plugin = BadStartPlugin(config={}, context=ctx)
        plugin.name = "bad_start"

        engine = PipelineEngine(stages=[plugin])
        engine._plugin_names.add("bad_start")

        # start() should not raise
        await engine.start()
        assert plugin.enabled is False

    @pytest.mark.asyncio
    async def test_stop_reverse_order(self):
        """Stages are stopped in reverse order."""
        stop_order: list[str] = []

        class TrackingPlugin(PluginStage):
            async def stop(self) -> None:
                stop_order.append(self.name)

            async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
                return events

        ctx = _make_context()
        first = TrackingPlugin(config={}, context=ctx)
        first.name = "first"
        second = TrackingPlugin(config={}, context=ctx)
        second.name = "second"
        third = TrackingPlugin(config={}, context=ctx)
        third.name = "third"

        engine = PipelineEngine(stages=[first, second, third])
        await engine.stop()

        assert stop_order == ["third", "second", "first"]


# ===========================================================================
# Engine introspection
# ===========================================================================


class TestEngineIntrospection:
    def test_get_stage_by_name(self):
        plugin = _make_plugin(PassThroughPlugin, "my_plugin")
        engine = PipelineEngine(stages=[plugin])
        assert engine.get_stage_by_name("my_plugin") is plugin
        assert engine.get_stage_by_name("nonexistent") is None

    def test_get_stage_by_type(self):
        plugin = _make_plugin(PassThroughPlugin, "my_plugin")
        engine = PipelineEngine(stages=[plugin])
        found = engine.get_stage(PassThroughPlugin)
        assert found is plugin
        assert engine.get_stage(RssiFilterPlugin) is None

    def test_get_stages_info_includes_plugins(self):
        plugin = _make_plugin(PassThroughPlugin, "my_plugin")
        engine = PipelineEngine(stages=[plugin])
        engine._plugin_names.add("my_plugin")

        info = engine.get_stages_info()
        assert len(info) == 1
        assert info[0]["name"] == "my_plugin"
        assert info[0]["is_plugin"] is True
        assert info[0]["enabled"] is True

    def test_register_plugin_stage(self):
        engine = PipelineEngine()
        plugin = _make_plugin(PassThroughPlugin, "new_plugin")
        engine.register_plugin_stage(plugin)

        assert "new_plugin" in engine._plugin_names
        assert "new_plugin" in engine._plugin_stats
        assert engine.stages[-1] is plugin
