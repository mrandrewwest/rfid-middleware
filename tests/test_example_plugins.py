"""Tests for the example plugins in plugins/examples/.

Covers: rssi_logger (pass-through + logging), epc_transformer (strip/add prefix,
uppercase/lowercase), http_forwarder (HTTP calls, network error resilience),
threshold_alert (RSSI anomaly, cooldown), database_writer (accumulation).
"""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

from rfid_middleware.pipeline.base import EnrichmentData, TagReadEvent
from tests.helpers import make_event


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------


def _make_context(
    *,
    enrichment_cache: dict[str, EnrichmentData] | None = None,
) -> MagicMock:
    """Create a minimal mock PluginContext."""
    ctx = MagicMock()
    ctx.logger = MagicMock()
    ctx.logger.bind.return_value = ctx.logger
    ctx.enrichment_cache = enrichment_cache
    ctx.zone_map = None
    ctx.http_client = AsyncMock(spec=httpx.AsyncClient)
    ctx.session_factory = MagicMock()

    def _get_enrichment(epc: str) -> EnrichmentData | None:
        if enrichment_cache is None:
            return None
        return enrichment_cache.get(epc)

    ctx.get_enrichment = _get_enrichment
    ctx.resolve_zone.return_value = None
    return ctx


# ===========================================================================
# RssiLoggerPlugin
# ===========================================================================


class TestRssiLoggerPlugin:
    def _make_plugin(self, config: dict[str, Any] | None = None) -> Any:
        from plugins.examples.rssi_logger import RssiLoggerPlugin
        ctx = _make_context()
        plugin = RssiLoggerPlugin(config=config or {}, context=ctx)
        plugin.name = "rssi-logger"
        return plugin

    @pytest.mark.asyncio
    async def test_pass_through(self):
        """All events pass through unchanged."""
        plugin = self._make_plugin()
        await plugin.start()

        events = [make_event(rssi=r) for r in [-30.0, -45.0, -60.0, -75.0, -90.0]]
        result = await plugin.process(events)

        assert len(result) == 5
        assert result is events

    @pytest.mark.asyncio
    async def test_log_messages_emitted(self):
        """Structured log messages are emitted for each event."""
        plugin = self._make_plugin({"log_level": "info"})
        await plugin.start()

        events = [make_event(epc="E280AAAA"), make_event(epc="E280BBBB")]
        await plugin.process(events)

        # The logger's info method should have been called for each event
        assert plugin._logger.info.call_count >= 2

    @pytest.mark.asyncio
    async def test_custom_log_level(self):
        """Plugin respects the configured log_level."""
        plugin = self._make_plugin({"log_level": "debug"})
        await plugin.start()

        events = [make_event()]
        await plugin.process(events)

        assert plugin._logger.debug.call_count >= 1

    @pytest.mark.asyncio
    async def test_stage_type(self):
        plugin = self._make_plugin()
        assert plugin.stage_type == "rssi_logger"


# ===========================================================================
# EpcTransformerPlugin
# ===========================================================================


class TestEpcTransformerStripPrefix:
    def _make_plugin(self, config: dict[str, Any]) -> Any:
        from plugins.examples.epc_transformer import EpcTransformerPlugin
        ctx = _make_context()
        plugin = EpcTransformerPlugin(config=config, context=ctx)
        plugin.name = "epc-transformer"
        return plugin

    @pytest.mark.asyncio
    async def test_strip_prefix(self):
        plugin = self._make_plugin({"action": "strip_prefix", "prefix": "E280"})
        await plugin.start()

        events = [make_event(epc="E2801234ABCD")]
        result = await plugin.process(events)

        assert len(result) == 1
        assert result[0].epc == "1234ABCD"

    @pytest.mark.asyncio
    async def test_strip_prefix_no_match(self):
        """EPC without the prefix is returned unchanged."""
        plugin = self._make_plugin({"action": "strip_prefix", "prefix": "E280"})
        await plugin.start()

        events = [make_event(epc="F1001234ABCD")]
        result = await plugin.process(events)

        assert result[0].epc == "F1001234ABCD"

    @pytest.mark.asyncio
    async def test_stats_tracked(self):
        plugin = self._make_plugin({"action": "strip_prefix", "prefix": "E280"})
        await plugin.start()

        events = [make_event(epc="E280XXXX"), make_event(epc="F100YYYY")]
        await plugin.process(events)

        stats = plugin.get_stats()
        assert stats["transformed"] == 2
        assert stats["errors"] == 0
        assert stats["action"] == "strip_prefix"
        assert stats["prefix"] == "E280"


class TestEpcTransformerAddPrefix:
    def _make_plugin(self, config: dict[str, Any]) -> Any:
        from plugins.examples.epc_transformer import EpcTransformerPlugin
        ctx = _make_context()
        plugin = EpcTransformerPlugin(config=config, context=ctx)
        plugin.name = "epc-transformer"
        return plugin

    @pytest.mark.asyncio
    async def test_add_prefix(self):
        plugin = self._make_plugin({"action": "add_prefix", "prefix": "SITE1_"})
        await plugin.start()

        events = [make_event(epc="ABC123")]
        result = await plugin.process(events)

        assert result[0].epc == "SITE1_ABC123"

    @pytest.mark.asyncio
    async def test_add_prefix_idempotent(self):
        """Adding prefix to EPC that already has it is a no-op."""
        plugin = self._make_plugin({"action": "add_prefix", "prefix": "SITE1_"})
        await plugin.start()

        events = [make_event(epc="SITE1_ABC123")]
        result = await plugin.process(events)

        assert result[0].epc == "SITE1_ABC123"


class TestEpcTransformerCase:
    def _make_plugin(self, config: dict[str, Any]) -> Any:
        from plugins.examples.epc_transformer import EpcTransformerPlugin
        ctx = _make_context()
        plugin = EpcTransformerPlugin(config=config, context=ctx)
        plugin.name = "epc-transformer"
        return plugin

    @pytest.mark.asyncio
    async def test_uppercase(self):
        plugin = self._make_plugin({"action": "uppercase"})
        await plugin.start()

        events = [make_event(epc="abc123def")]
        result = await plugin.process(events)

        assert result[0].epc == "ABC123DEF"

    @pytest.mark.asyncio
    async def test_lowercase(self):
        plugin = self._make_plugin({"action": "lowercase"})
        await plugin.start()

        events = [make_event(epc="ABC123DEF")]
        result = await plugin.process(events)

        assert result[0].epc == "abc123def"


class TestEpcTransformerValidation:
    def test_invalid_action_raises(self):
        from plugins.examples.epc_transformer import EpcTransformerPlugin
        ctx = _make_context()
        with pytest.raises(ValueError, match="Invalid action"):
            EpcTransformerPlugin(config={"action": "reverse"}, context=ctx)

    def test_strip_prefix_requires_prefix(self):
        from plugins.examples.epc_transformer import EpcTransformerPlugin
        ctx = _make_context()
        with pytest.raises(ValueError, match="non-empty"):
            EpcTransformerPlugin(
                config={"action": "strip_prefix", "prefix": ""}, context=ctx
            )

    def test_add_prefix_requires_prefix(self):
        from plugins.examples.epc_transformer import EpcTransformerPlugin
        ctx = _make_context()
        with pytest.raises(ValueError, match="non-empty"):
            EpcTransformerPlugin(
                config={"action": "add_prefix"}, context=ctx
            )


# ===========================================================================
# HttpForwarderPlugin
# ===========================================================================


class TestHttpForwarderPlugin:
    def _make_plugin(
        self,
        config: dict[str, Any] | None = None,
        *,
        http_client: Any = None,
    ) -> Any:
        from plugins.examples.http_forwarder import HttpForwarderPlugin
        ctx = _make_context()
        if http_client is not None:
            ctx.http_client = http_client
        cfg = config or {"url": "http://example.com/api", "batch_size": 1}
        plugin = HttpForwarderPlugin(config=cfg, context=ctx)
        plugin.name = "http-forwarder"
        return plugin

    @pytest.mark.asyncio
    async def test_events_pass_through(self):
        """HTTP forwarder never filters events."""
        plugin = self._make_plugin()
        await plugin.start()

        events = [make_event() for _ in range(3)]
        result = await plugin.process(events)

        assert len(result) == 3
        await plugin.stop()

    @pytest.mark.asyncio
    async def test_http_requests_made(self):
        """Events are forwarded via HTTP POST."""
        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_response = MagicMock()
        mock_response.raise_for_status = MagicMock()
        mock_client.request.return_value = mock_response

        plugin = self._make_plugin(
            {"url": "http://example.com/api", "batch_size": 1},
            http_client=mock_client,
        )
        await plugin.start()

        events = [make_event(epc="EPC1"), make_event(epc="EPC2"), make_event(epc="EPC3")]
        await plugin.process(events)

        # Fire-and-forget tasks need a moment to execute
        await asyncio.sleep(0.1)

        # With batch_size=1, each event triggers a send
        assert mock_client.request.call_count == 3
        await plugin.stop()

    @pytest.mark.asyncio
    async def test_network_error_does_not_disrupt_pipeline(self):
        """Network errors are logged but events still pass through."""
        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_client.request.side_effect = httpx.ConnectError("connection refused")

        plugin = self._make_plugin(
            {"url": "http://unreachable:9999/api", "batch_size": 1},
            http_client=mock_client,
        )
        await plugin.start()

        events = [make_event()]
        result = await plugin.process(events)

        assert len(result) == 1

        # Let fire-and-forget tasks run
        await asyncio.sleep(0.1)

        # Error was logged
        stats = plugin.get_stats()
        assert stats["errors"] >= 1
        await plugin.stop()

    @pytest.mark.asyncio
    async def test_zone_filter(self):
        """Only events from configured zones are forwarded."""
        mock_client = AsyncMock(spec=httpx.AsyncClient)
        mock_response = MagicMock()
        mock_response.raise_for_status = MagicMock()
        mock_client.request.return_value = mock_response

        plugin = self._make_plugin(
            {
                "url": "http://example.com/api",
                "batch_size": 1,
                "filter_zones": ["dock-1"],
            },
            http_client=mock_client,
        )
        await plugin.start()

        e1 = make_event()
        e1.zone = "dock-1"
        e2 = make_event()
        e2.zone = "floor"
        e3 = make_event()
        e3.zone = None

        result = await plugin.process([e1, e2, e3])
        # All events pass through regardless of zone filter
        assert len(result) == 3

        # But only zone dock-1 gets forwarded
        await asyncio.sleep(0.1)
        assert mock_client.request.call_count == 1
        await plugin.stop()

    def test_url_required(self):
        from plugins.examples.http_forwarder import HttpForwarderPlugin
        ctx = _make_context()
        with pytest.raises(ValueError, match="url"):
            HttpForwarderPlugin(config={"url": ""}, context=ctx)

    def test_invalid_method(self):
        from plugins.examples.http_forwarder import HttpForwarderPlugin
        ctx = _make_context()
        with pytest.raises(ValueError, match="Invalid method"):
            HttpForwarderPlugin(
                config={"url": "http://x.com", "method": "DELETE"}, context=ctx
            )


# ===========================================================================
# ThresholdAlertPlugin
# ===========================================================================


class TestThresholdAlertRssiAnomaly:
    def _make_plugin(
        self,
        config: dict[str, Any] | None = None,
        *,
        enrichment_cache: dict[str, EnrichmentData] | None = None,
    ) -> Any:
        from plugins.examples.threshold_alert import ThresholdAlertPlugin
        ctx = _make_context(enrichment_cache=enrichment_cache)
        cfg = config or {
            "rules": [{"type": "rssi_anomaly", "min_rssi": -30.0}],
            "cooldown_seconds": 60.0,
        }
        plugin = ThresholdAlertPlugin(config=cfg, context=ctx)
        plugin.name = "threshold-alert"
        return plugin

    @pytest.mark.asyncio
    async def test_alert_triggers_on_high_rssi(self):
        """Alert fires when RSSI is above min_rssi."""
        plugin = self._make_plugin()
        await plugin.start()

        events = [make_event(rssi=-25.0)]
        result = await plugin.process(events)

        # Events always pass through
        assert len(result) == 1
        stats = plugin.get_stats()
        assert stats["alerts_fired"] == 1

    @pytest.mark.asyncio
    async def test_no_alert_below_threshold(self):
        """No alert when RSSI is below min_rssi."""
        plugin = self._make_plugin()
        await plugin.start()

        events = [make_event(rssi=-45.0)]
        await plugin.process(events)

        stats = plugin.get_stats()
        assert stats["alerts_fired"] == 0

    @pytest.mark.asyncio
    async def test_events_always_pass_through(self):
        """Alerting never drops events."""
        plugin = self._make_plugin()
        await plugin.start()

        events = [make_event(rssi=-25.0), make_event(rssi=-90.0)]
        result = await plugin.process(events)
        assert len(result) == 2

    @pytest.mark.asyncio
    async def test_enrichment_in_alert(self):
        """Alert includes product name from enrichment cache."""
        cache = {
            "E28011700000021519A04BC8": EnrichmentData(
                product_name="Widget A",
            )
        }
        plugin = self._make_plugin(enrichment_cache=cache)
        await plugin.start()

        events = [make_event(rssi=-25.0)]
        await plugin.process(events)

        # The plugin should have accessed enrichment — check via logger
        assert plugin._logger.warning.called
        call_kwargs = plugin._logger.warning.call_args
        assert call_kwargs is not None


class TestThresholdAlertCooldown:
    def _make_plugin(self, cooldown_seconds: float = 60.0) -> Any:
        from plugins.examples.threshold_alert import ThresholdAlertPlugin
        ctx = _make_context()
        config = {
            "rules": [{"type": "rssi_anomaly", "min_rssi": -30.0}],
            "cooldown_seconds": cooldown_seconds,
        }
        plugin = ThresholdAlertPlugin(config=config, context=ctx)
        plugin.name = "threshold-alert"
        return plugin

    @pytest.mark.asyncio
    async def test_cooldown_suppresses_duplicate(self):
        """Same EPC + same rule type is suppressed within cooldown window."""
        plugin = self._make_plugin(cooldown_seconds=60.0)
        await plugin.start()

        epc = "E28011700000021519A04BC8"
        events = [make_event(epc=epc, rssi=-25.0)]

        # First alert fires
        await plugin.process(events)
        assert plugin.get_stats()["alerts_fired"] == 1

        # Second alert is suppressed
        await plugin.process(events)
        assert plugin.get_stats()["alerts_fired"] == 1
        assert plugin.get_stats()["alerts_suppressed"] == 1

    @pytest.mark.asyncio
    async def test_cooldown_expires(self):
        """After cooldown expires, alert fires again."""
        plugin = self._make_plugin(cooldown_seconds=0.1)
        await plugin.start()

        epc = "E28011700000021519A04BC8"
        events = [make_event(epc=epc, rssi=-25.0)]

        await plugin.process(events)
        assert plugin.get_stats()["alerts_fired"] == 1

        # Wait for cooldown to expire
        await asyncio.sleep(0.15)

        await plugin.process(events)
        assert plugin.get_stats()["alerts_fired"] == 2

    @pytest.mark.asyncio
    async def test_different_epcs_not_affected_by_cooldown(self):
        """Cooldown is per-EPC — different EPCs alert independently."""
        plugin = self._make_plugin(cooldown_seconds=60.0)
        await plugin.start()

        events1 = [make_event(epc="EPC_AAAA", rssi=-25.0)]
        events2 = [make_event(epc="EPC_BBBB", rssi=-25.0)]

        await plugin.process(events1)
        await plugin.process(events2)

        assert plugin.get_stats()["alerts_fired"] == 2


class TestThresholdAlertUnexpectedZone:
    def _make_plugin(self) -> Any:
        from plugins.examples.threshold_alert import ThresholdAlertPlugin
        ctx = _make_context()
        config = {
            "rules": [
                {
                    "type": "unexpected_zone",
                    "expected_zones": ["dock-1", "staging"],
                }
            ],
            "cooldown_seconds": 0.0,  # disable cooldown for testing
        }
        plugin = ThresholdAlertPlugin(config=config, context=ctx)
        plugin.name = "threshold-alert"
        return plugin

    @pytest.mark.asyncio
    async def test_unexpected_zone_triggers(self):
        plugin = self._make_plugin()
        await plugin.start()

        event = make_event()
        event.zone = "warehouse"
        await plugin.process([event])

        assert plugin.get_stats()["alerts_fired"] == 1

    @pytest.mark.asyncio
    async def test_expected_zone_no_alert(self):
        plugin = self._make_plugin()
        await plugin.start()

        event = make_event()
        event.zone = "dock-1"
        await plugin.process([event])

        assert plugin.get_stats()["alerts_fired"] == 0

    @pytest.mark.asyncio
    async def test_no_zone_no_alert(self):
        """Events without a zone assignment do not trigger."""
        plugin = self._make_plugin()
        await plugin.start()

        event = make_event()
        event.zone = None
        await plugin.process([event])

        assert plugin.get_stats()["alerts_fired"] == 0


# ===========================================================================
# DatabaseWriterPlugin (unit tests only — no DB)
# ===========================================================================


class TestDatabaseWriterPlugin:
    def _make_plugin(self, config: dict[str, Any] | None = None) -> Any:
        from plugins.examples.database_writer import DatabaseWriterPlugin
        ctx = _make_context()
        # Mock the session factory for _ensure_table
        mock_session = AsyncMock()
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=False)
        ctx.session_factory.return_value = mock_session
        cfg = config or {"table_name": "test_summary", "write_interval_seconds": 10.0}
        plugin = DatabaseWriterPlugin(config=cfg, context=ctx)
        plugin.name = "db-writer"
        return plugin

    @pytest.mark.asyncio
    async def test_accumulates_events(self):
        """Events are accumulated in memory."""
        plugin = self._make_plugin()
        # Skip start() to avoid background task and table creation
        plugin._table_created = True

        events = [
            make_event(epc="EPC_A", rssi=-30.0),
            make_event(epc="EPC_A", rssi=-40.0),
            make_event(epc="EPC_B", rssi=-50.0),
        ]
        result = await plugin.process(events)

        assert len(result) == 3  # pass-through
        assert "EPC_A" in plugin._accumulator
        assert "EPC_B" in plugin._accumulator
        assert plugin._accumulator["EPC_A"]["read_count"] == 2
        assert plugin._accumulator["EPC_B"]["read_count"] == 1

    @pytest.mark.asyncio
    async def test_pass_through(self):
        """All events pass through unchanged."""
        plugin = self._make_plugin()
        plugin._table_created = True

        events = [make_event() for _ in range(5)]
        result = await plugin.process(events)
        assert len(result) == 5

    def test_stage_type(self):
        plugin = self._make_plugin()
        assert plugin.stage_type == "custom_db_writer"

    @pytest.mark.asyncio
    async def test_stats(self):
        plugin = self._make_plugin()
        plugin._table_created = True

        events = [make_event(epc="A"), make_event(epc="B")]
        await plugin.process(events)

        stats = plugin.get_stats()
        assert stats["buffered_epcs"] == 2
        assert stats["total_flushed"] == 0
        assert stats["table_name"] == "test_summary"
        assert stats["table_created"] is True
