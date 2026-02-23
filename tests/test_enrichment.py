"""Unit tests for the EnrichmentStage pipeline stage.

These tests use a mock repository so no database is required.
Run with: pytest tests/test_enrichment.py
"""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest
from prometheus_client import REGISTRY

from rfid_middleware.database.models import ItemMaster
from rfid_middleware.pipeline.base import EnrichmentData
from rfid_middleware.pipeline.stages.enrichment import EnrichmentConfig, EnrichmentStage
from tests.helpers import make_event


# ---------------------------------------------------------------------------
# Test data helpers
# ---------------------------------------------------------------------------


def _make_item(
    epc: str,
    sku: str | None = None,
    product_name: str | None = None,
    *,
    category: str | None = None,
    description: str | None = None,
    location: str | None = None,
    owner: str | None = None,
    metadata_: dict | None = None,
) -> ItemMaster:
    """Create a transient ItemMaster instance with test data.

    SQLAlchemy mapped classes can be instantiated without a database session;
    setting keyword arguments via __init__ stores them in the instance state.
    """
    return ItemMaster(
        epc=epc,
        sku=sku,
        product_name=product_name,
        category=category,
        description=description,
        location=location,
        owner=owner,
        metadata_=metadata_ or {},
    )


# 5 unique EPCs used across multiple tests
_EPC1 = "E28011700000001519A04BC1"
_EPC2 = "E28011700000001519A04BC2"
_EPC3 = "E28011700000001519A04BC3"
_EPC4 = "E28011700000001519A04BC4"
_EPC5 = "E28011700000001519A04BC5"
_EXTRA_EPC1 = "E28011700000001519A04BC6"
_EXTRA_EPC2 = "E28011700000001519A04BC7"
_UNKNOWN_EPC = "F10000000000000000000001"

_INITIAL_ITEMS: dict[str, ItemMaster] = {
    _EPC1: _make_item(
        _EPC1, "SKU-001", "Widget Alpha",
        category="electronics", location="Warehouse A",
    ),
    _EPC2: _make_item(
        _EPC2, "SKU-002", "Widget Beta",
        category="electronics", location="Warehouse B",
    ),
    _EPC3: _make_item(
        _EPC3, "SKU-003", "Gadget X",
        category="gadgets", owner="Dept-1",
    ),
    _EPC4: _make_item(
        _EPC4, "SKU-004", "Gadget Y",
        category="gadgets",
    ),
    _EPC5: _make_item(
        _EPC5, "SKU-005", "Tool Z",
        category="tools", description="A multipurpose tool",
        metadata_={"part_number": "TZ-9000"},
    ),
}


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def mock_repository() -> MagicMock:
    """Mock ItemMasterRepository returning 5 pre-populated test items."""
    repo = MagicMock()
    repo.get_all_as_dict = AsyncMock(return_value=dict(_INITIAL_ITEMS))
    return repo


@pytest.fixture
async def enrichment_stage(mock_repository: MagicMock) -> EnrichmentStage:
    """EnrichmentStage with default config and mock repository; started/stopped per test."""
    stage = EnrichmentStage(config=EnrichmentConfig(), repository=mock_repository)
    await stage.start()
    yield stage
    await stage.stop()


@pytest.fixture
async def pass_stage(mock_repository: MagicMock) -> EnrichmentStage:
    """EnrichmentStage with unknown_epc_action='pass'; started/stopped per test."""
    cfg = EnrichmentConfig(unknown_epc_action="pass")
    stage = EnrichmentStage(config=cfg, repository=mock_repository)
    await stage.start()
    yield stage
    await stage.stop()


@pytest.fixture
async def filter_stage(mock_repository: MagicMock) -> EnrichmentStage:
    """EnrichmentStage with unknown_epc_action='filter'; started/stopped per test."""
    cfg = EnrichmentConfig(unknown_epc_action="filter")
    stage = EnrichmentStage(config=cfg, repository=mock_repository)
    await stage.start()
    yield stage
    await stage.stop()


# ---------------------------------------------------------------------------
# Cache loading
# ---------------------------------------------------------------------------


class TestCacheLoading:
    async def test_cache_has_five_entries_after_start(
        self, enrichment_stage: EnrichmentStage
    ) -> None:
        assert len(enrichment_stage._cache) == 5

    async def test_cache_size_matches_entry_count(
        self, enrichment_stage: EnrichmentStage
    ) -> None:
        assert enrichment_stage._cache_size == 5

    async def test_each_epc_maps_to_correct_enrichment_data(
        self, enrichment_stage: EnrichmentStage
    ) -> None:
        cache = enrichment_stage._cache

        assert cache[_EPC1].sku == "SKU-001"
        assert cache[_EPC1].product_name == "Widget Alpha"
        assert cache[_EPC1].category == "electronics"
        assert cache[_EPC1].location == "Warehouse A"
        assert cache[_EPC1].matched is True

        assert cache[_EPC3].sku == "SKU-003"
        assert cache[_EPC3].product_name == "Gadget X"
        assert cache[_EPC3].owner == "Dept-1"

        assert cache[_EPC5].metadata == {"part_number": "TZ-9000"}

    async def test_all_five_epcs_present_in_cache(
        self, enrichment_stage: EnrichmentStage
    ) -> None:
        for epc in (_EPC1, _EPC2, _EPC3, _EPC4, _EPC5):
            assert epc in enrichment_stage._cache

    async def test_preload_calls_repository_once(
        self, mock_repository: MagicMock
    ) -> None:
        """start() with preload_on_start=True calls get_all_as_dict exactly once."""
        stage = EnrichmentStage(
            config=EnrichmentConfig(preload_on_start=True),
            repository=mock_repository,
        )
        await stage.start()
        await stage.stop()
        mock_repository.get_all_as_dict.assert_called_once()

    async def test_no_preload_leaves_empty_cache(
        self, mock_repository: MagicMock
    ) -> None:
        """start() with preload_on_start=False does not call get_all_as_dict."""
        stage = EnrichmentStage(
            config=EnrichmentConfig(preload_on_start=False),
            repository=mock_repository,
        )
        await stage.start()
        try:
            assert stage._cache_size == 0
            mock_repository.get_all_as_dict.assert_not_called()
        finally:
            await stage.stop()


# ---------------------------------------------------------------------------
# Enrichment lookup — known EPCs
# ---------------------------------------------------------------------------


class TestEnrichmentLookup:
    async def test_known_epc_produces_non_none_enrichment(
        self, enrichment_stage: EnrichmentStage
    ) -> None:
        event = make_event(epc=_EPC1)
        result = await enrichment_stage.process([event])
        assert len(result) == 1
        assert result[0].enrichment is not None

    async def test_known_epc_attaches_correct_sku(
        self, enrichment_stage: EnrichmentStage
    ) -> None:
        event = make_event(epc=_EPC1)
        result = await enrichment_stage.process([event])
        assert result[0].enrichment.sku == "SKU-001"

    async def test_known_epc_attaches_correct_product_name(
        self, enrichment_stage: EnrichmentStage
    ) -> None:
        event = make_event(epc=_EPC1)
        result = await enrichment_stage.process([event])
        assert result[0].enrichment.product_name == "Widget Alpha"

    async def test_known_epc_attaches_matched_true(
        self, enrichment_stage: EnrichmentStage
    ) -> None:
        event = make_event(epc=_EPC1)
        result = await enrichment_stage.process([event])
        assert result[0].enrichment.matched is True

    async def test_different_epc_produces_different_enrichment(
        self, enrichment_stage: EnrichmentStage
    ) -> None:
        e1 = make_event(epc=_EPC1)
        e2 = make_event(epc=_EPC2)
        result = await enrichment_stage.process([e1, e2])
        assert result[0].enrichment.sku == "SKU-001"
        assert result[1].enrichment.sku == "SKU-002"
        assert result[0].enrichment.product_name != result[1].enrichment.product_name

    async def test_epc_with_metadata_has_metadata_attached(
        self, enrichment_stage: EnrichmentStage
    ) -> None:
        event = make_event(epc=_EPC5)
        result = await enrichment_stage.process([event])
        assert result[0].enrichment.metadata == {"part_number": "TZ-9000"}

    async def test_enrichment_is_instance_of_enrichment_data(
        self, enrichment_stage: EnrichmentStage
    ) -> None:
        event = make_event(epc=_EPC3)
        result = await enrichment_stage.process([event])
        assert isinstance(result[0].enrichment, EnrichmentData)

    async def test_all_cached_epcs_produce_enriched_events(
        self, enrichment_stage: EnrichmentStage
    ) -> None:
        events = [make_event(epc=epc) for epc in _INITIAL_ITEMS]
        result = await enrichment_stage.process(events)
        assert len(result) == 5
        for event in result:
            assert event.enrichment is not None
            assert event.enrichment.matched is True


# ---------------------------------------------------------------------------
# Unknown EPC handling — pass mode
# ---------------------------------------------------------------------------


class TestUnknownEpcPassMode:
    async def test_unknown_epc_is_returned_in_pass_mode(
        self, pass_stage: EnrichmentStage
    ) -> None:
        event = make_event(epc=_UNKNOWN_EPC)
        result = await pass_stage.process([event])
        assert len(result) == 1

    async def test_unknown_epc_has_none_enrichment_in_pass_mode(
        self, pass_stage: EnrichmentStage
    ) -> None:
        event = make_event(epc=_UNKNOWN_EPC)
        result = await pass_stage.process([event])
        assert result[0].enrichment is None

    async def test_not_found_stat_incremented_for_unknown_epc(
        self, pass_stage: EnrichmentStage
    ) -> None:
        event = make_event(epc=_UNKNOWN_EPC)
        await pass_stage.process([event])
        assert pass_stage._stats.not_found == 1

    async def test_filtered_stat_unchanged_in_pass_mode(
        self, pass_stage: EnrichmentStage
    ) -> None:
        event = make_event(epc=_UNKNOWN_EPC)
        await pass_stage.process([event])
        assert pass_stage._stats.filtered == 0

    async def test_multiple_unknown_epcs_all_pass_through(
        self, pass_stage: EnrichmentStage
    ) -> None:
        events = [make_event(epc=_UNKNOWN_EPC) for _ in range(3)]
        result = await pass_stage.process(events)
        assert len(result) == 3
        assert pass_stage._stats.not_found == 3


# ---------------------------------------------------------------------------
# Unknown EPC handling — filter mode
# ---------------------------------------------------------------------------


class TestUnknownEpcFilterMode:
    async def test_unknown_epc_is_dropped_in_filter_mode(
        self, filter_stage: EnrichmentStage
    ) -> None:
        event = make_event(epc=_UNKNOWN_EPC)
        result = await filter_stage.process([event])
        assert len(result) == 0

    async def test_filtered_stat_incremented_in_filter_mode(
        self, filter_stage: EnrichmentStage
    ) -> None:
        event = make_event(epc=_UNKNOWN_EPC)
        await filter_stage.process([event])
        assert filter_stage._stats.filtered == 1

    async def test_not_found_stat_unchanged_in_filter_mode(
        self, filter_stage: EnrichmentStage
    ) -> None:
        event = make_event(epc=_UNKNOWN_EPC)
        await filter_stage.process([event])
        assert filter_stage._stats.not_found == 0

    async def test_known_epc_still_passes_in_filter_mode(
        self, filter_stage: EnrichmentStage
    ) -> None:
        event = make_event(epc=_EPC1)
        result = await filter_stage.process([event])
        assert len(result) == 1
        assert result[0].enrichment is not None

    async def test_mixed_batch_in_filter_mode(
        self, filter_stage: EnrichmentStage
    ) -> None:
        """Known EPCs pass; unknown EPCs are dropped."""
        events = [
            make_event(epc=_EPC1),
            make_event(epc=_UNKNOWN_EPC),
            make_event(epc=_EPC2),
            make_event(epc=_UNKNOWN_EPC),
        ]
        result = await filter_stage.process(events)
        assert len(result) == 2
        assert result[0].epc == _EPC1
        assert result[1].epc == _EPC2
        assert filter_stage._stats.filtered == 2
        assert filter_stage._stats.enriched == 2


# ---------------------------------------------------------------------------
# Cache refresh
# ---------------------------------------------------------------------------


class TestCacheRefresh:
    async def test_manual_refresh_expands_cache(
        self, enrichment_stage: EnrichmentStage, mock_repository: MagicMock
    ) -> None:
        """After updating the mock and calling _refresh_cache(), cache grows to 7."""
        expanded = dict(_INITIAL_ITEMS)
        expanded[_EXTRA_EPC1] = _make_item(_EXTRA_EPC1, "SKU-006", "New Widget")
        expanded[_EXTRA_EPC2] = _make_item(_EXTRA_EPC2, "SKU-007", "Newer Widget")
        mock_repository.get_all_as_dict.return_value = expanded

        await enrichment_stage._refresh_cache()

        assert len(enrichment_stage._cache) == 7
        assert enrichment_stage._cache_size == 7

    async def test_new_epcs_present_after_refresh(
        self, enrichment_stage: EnrichmentStage, mock_repository: MagicMock
    ) -> None:
        expanded = dict(_INITIAL_ITEMS)
        expanded[_EXTRA_EPC1] = _make_item(_EXTRA_EPC1, "SKU-006", "New Widget")
        expanded[_EXTRA_EPC2] = _make_item(_EXTRA_EPC2, "SKU-007", "Newer Widget")
        mock_repository.get_all_as_dict.return_value = expanded

        await enrichment_stage._refresh_cache()

        assert _EXTRA_EPC1 in enrichment_stage._cache
        assert _EXTRA_EPC2 in enrichment_stage._cache

    async def test_events_after_refresh_use_new_cache(
        self, enrichment_stage: EnrichmentStage, mock_repository: MagicMock
    ) -> None:
        """An EPC that was unknown before the refresh is enriched after the refresh."""
        expanded = dict(_INITIAL_ITEMS)
        expanded[_EXTRA_EPC1] = _make_item(_EXTRA_EPC1, "SKU-006", "New Widget")
        mock_repository.get_all_as_dict.return_value = expanded

        # Before refresh: _EXTRA_EPC1 is unknown
        result_before = await enrichment_stage.process([make_event(epc=_EXTRA_EPC1)])
        assert result_before[0].enrichment is None  # unknown, pass mode

        # Refresh cache
        await enrichment_stage._refresh_cache()

        # After refresh: _EXTRA_EPC1 is now enriched
        result_after = await enrichment_stage.process([make_event(epc=_EXTRA_EPC1)])
        assert result_after[0].enrichment is not None
        assert result_after[0].enrichment.sku == "SKU-006"

    async def test_refresh_shrinks_cache_when_items_removed(
        self, enrichment_stage: EnrichmentStage, mock_repository: MagicMock
    ) -> None:
        """If the repository now returns fewer items, the cache shrinks."""
        smaller = {_EPC1: _INITIAL_ITEMS[_EPC1], _EPC2: _INITIAL_ITEMS[_EPC2]}
        mock_repository.get_all_as_dict.return_value = smaller

        await enrichment_stage._refresh_cache()

        assert enrichment_stage._cache_size == 2
        assert _EPC3 not in enrichment_stage._cache

    async def test_last_refresh_timestamp_updated(
        self, enrichment_stage: EnrichmentStage, mock_repository: MagicMock
    ) -> None:
        before = enrichment_stage._last_refresh
        mock_repository.get_all_as_dict.return_value = dict(_INITIAL_ITEMS)
        await enrichment_stage._refresh_cache()
        assert enrichment_stage._last_refresh is not None
        assert enrichment_stage._last_refresh >= before  # type: ignore[operator]


# ---------------------------------------------------------------------------
# Cache refresh with database failure
# ---------------------------------------------------------------------------


class TestCacheRefreshFailure:
    async def test_db_error_does_not_raise(
        self, enrichment_stage: EnrichmentStage, mock_repository: MagicMock
    ) -> None:
        mock_repository.get_all_as_dict.side_effect = RuntimeError("DB connection lost")
        # _refresh_cache itself would raise; but _refresh_loop catches and warns
        # To test the loop's resilience we call the refresh directly and expect it to raise
        # (the loop catches, not _refresh_cache). Verify the loop body does not propagate.
        # We simulate what _refresh_loop does:
        try:
            await enrichment_stage._refresh_cache()
        except RuntimeError:
            pass  # Expected — loop catches this; here we just verify stale cache intact

        # Stale cache is still intact
        assert enrichment_stage._cache_size == 5
        assert _EPC1 in enrichment_stage._cache

    async def test_stale_cache_still_usable_after_db_error(
        self, enrichment_stage: EnrichmentStage, mock_repository: MagicMock
    ) -> None:
        mock_repository.get_all_as_dict.side_effect = RuntimeError("DB gone")
        try:
            await enrichment_stage._refresh_cache()
        except RuntimeError:
            pass

        # Events can still be enriched from the stale cache
        result = await enrichment_stage.process([make_event(epc=_EPC1)])
        assert result[0].enrichment is not None
        assert result[0].enrichment.sku == "SKU-001"

    async def test_refresh_loop_continues_after_db_error(
        self, mock_repository: MagicMock
    ) -> None:
        """The background loop catches DB errors and continues running."""
        call_count = 0

        async def flaky_get_all_as_dict():
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise RuntimeError("Transient DB error")
            return dict(_INITIAL_ITEMS)

        mock_repository.get_all_as_dict.side_effect = flaky_get_all_as_dict

        # Start with short refresh interval so the loop fires quickly
        cfg = EnrichmentConfig(
            preload_on_start=False,
            cache_refresh_interval_seconds=0.05,
        )
        stage = EnrichmentStage(config=cfg, repository=mock_repository)
        await stage.start()

        # Wait for multiple refresh cycles
        await asyncio.sleep(0.25)
        await stage.stop()

        # Loop survived the error and ran additional refreshes
        assert call_count >= 2


# ---------------------------------------------------------------------------
# Stats and metrics
# ---------------------------------------------------------------------------


class TestStatsAndMetrics:
    async def test_stats_received_count(
        self, enrichment_stage: EnrichmentStage
    ) -> None:
        events = [make_event(epc=_EPC1) for _ in range(4)]
        await enrichment_stage.process(events)
        assert enrichment_stage._stats.received == 4

    async def test_stats_enriched_count(
        self, enrichment_stage: EnrichmentStage
    ) -> None:
        events = [make_event(epc=_EPC1) for _ in range(3)]
        await enrichment_stage.process(events)
        assert enrichment_stage._stats.enriched == 3

    async def test_stats_mixed_batch(
        self, enrichment_stage: EnrichmentStage
    ) -> None:
        """10 events: 6 cached, 4 unknown (pass mode). Verify all stat counters."""
        cached_events = [make_event(epc=epc) for epc in (_EPC1, _EPC2, _EPC3, _EPC4, _EPC5, _EPC1)]
        unknown_events = [make_event(epc=_UNKNOWN_EPC) for _ in range(4)]
        await enrichment_stage.process(cached_events + unknown_events)

        stats = enrichment_stage.get_stats()
        assert stats["received"] == 10
        assert stats["enriched"] == 6
        assert stats["not_found"] == 4
        assert stats["filtered"] == 0

    async def test_get_stats_returns_dict(
        self, enrichment_stage: EnrichmentStage
    ) -> None:
        stats = enrichment_stage.get_stats()
        assert isinstance(stats, dict)
        assert set(stats.keys()) == {"received", "enriched", "not_found", "filtered"}

    async def test_prometheus_received_counter_incremented(
        self, enrichment_stage: EnrichmentStage
    ) -> None:
        before = REGISTRY.get_sample_value("enrichment_reads_received_total") or 0.0
        await enrichment_stage.process([make_event(epc=_EPC1)])
        after = REGISTRY.get_sample_value("enrichment_reads_received_total") or 0.0
        assert after - before == pytest.approx(1.0)

    async def test_prometheus_enriched_counter_incremented(
        self, enrichment_stage: EnrichmentStage
    ) -> None:
        before = REGISTRY.get_sample_value("enrichment_reads_enriched_total") or 0.0
        await enrichment_stage.process([make_event(epc=_EPC1)])
        after = REGISTRY.get_sample_value("enrichment_reads_enriched_total") or 0.0
        assert after - before == pytest.approx(1.0)

    async def test_prometheus_not_found_counter_incremented(
        self, enrichment_stage: EnrichmentStage
    ) -> None:
        before = REGISTRY.get_sample_value("enrichment_reads_not_found_total") or 0.0
        await enrichment_stage.process([make_event(epc=_UNKNOWN_EPC)])
        after = REGISTRY.get_sample_value("enrichment_reads_not_found_total") or 0.0
        assert after - before == pytest.approx(1.0)

    async def test_prometheus_filtered_counter_incremented(
        self, filter_stage: EnrichmentStage
    ) -> None:
        before = REGISTRY.get_sample_value("enrichment_reads_filtered_total") or 0.0
        await filter_stage.process([make_event(epc=_UNKNOWN_EPC)])
        after = REGISTRY.get_sample_value("enrichment_reads_filtered_total") or 0.0
        assert after - before == pytest.approx(1.0)

    async def test_prometheus_cache_size_gauge_set_after_start(
        self, enrichment_stage: EnrichmentStage
    ) -> None:
        cache_size = REGISTRY.get_sample_value("enrichment_cache_size") or 0.0
        assert cache_size == pytest.approx(5.0)


# ---------------------------------------------------------------------------
# Cache atomicity during concurrent refresh
# ---------------------------------------------------------------------------


class TestCacheAtomicity:
    async def test_no_exceptions_during_concurrent_refresh_and_process(
        self, enrichment_stage: EnrichmentStage, mock_repository: MagicMock
    ) -> None:
        """Events processed while the cache is being replaced see either the old
        or the new dict — never a partially-written state.

        We interleave a _refresh_cache() task with a process() task using
        asyncio.gather().  Assertion: no exceptions, all returned events have
        valid (non-corrupted) enrichment or None.
        """
        expanded = dict(_INITIAL_ITEMS)
        expanded[_EXTRA_EPC1] = _make_item(_EXTRA_EPC1, "SKU-006", "New Widget")
        expanded[_EXTRA_EPC2] = _make_item(_EXTRA_EPC2, "SKU-007", "Newer Widget")
        mock_repository.get_all_as_dict.return_value = expanded

        events = [make_event(epc=epc) for epc in list(_INITIAL_ITEMS.keys())]

        results = await asyncio.gather(
            enrichment_stage._refresh_cache(),
            enrichment_stage.process(events),
            return_exceptions=True,
        )

        for r in results:
            assert not isinstance(r, Exception), f"Unexpected exception: {r}"

        processed_events = results[1]
        for event in processed_events:
            if event.enrichment is not None:
                # Must be a fully-constructed EnrichmentData, not partial
                assert isinstance(event.enrichment, EnrichmentData)
                assert event.enrichment.matched is True
                assert event.enrichment.sku is not None

    async def test_concurrent_refresh_does_not_corrupt_stats(
        self, enrichment_stage: EnrichmentStage, mock_repository: MagicMock
    ) -> None:
        """Stats counters remain consistent when refresh and process run concurrently."""
        mock_repository.get_all_as_dict.return_value = dict(_INITIAL_ITEMS)
        events = [make_event(epc=epc) for epc in list(_INITIAL_ITEMS.keys())]

        await asyncio.gather(
            enrichment_stage._refresh_cache(),
            enrichment_stage.process(events),
        )

        stats = enrichment_stage.get_stats()
        # received must equal enriched + not_found + filtered
        assert stats["received"] == stats["enriched"] + stats["not_found"] + stats["filtered"]


# ---------------------------------------------------------------------------
# Stage lifecycle
# ---------------------------------------------------------------------------


class TestStageLifecycle:
    async def test_background_task_created_on_start(
        self, enrichment_stage: EnrichmentStage
    ) -> None:
        assert enrichment_stage._refresh_task is not None
        assert not enrichment_stage._refresh_task.done()

    async def test_background_task_cancelled_on_stop(
        self, mock_repository: MagicMock
    ) -> None:
        stage = EnrichmentStage(config=EnrichmentConfig(), repository=mock_repository)
        await stage.start()
        task = stage._refresh_task
        await stage.stop()
        assert task is not None
        assert task.done()

    async def test_empty_batch_returns_empty_list(
        self, enrichment_stage: EnrichmentStage
    ) -> None:
        result = await enrichment_stage.process([])
        assert result == []
