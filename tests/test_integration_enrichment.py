"""End-to-end integration tests for the enrichment pipeline stage.

Requires a running TimescaleDB / PostgreSQL instance at localhost:5432.
Mosquitto is NOT required — these tests drive the pipeline directly without MQTT.

Start the Docker stack first::

    .\\scripts\\start.ps1

Run with::

    pytest -m integration tests/test_integration_enrichment.py
"""

from __future__ import annotations

import asyncio
import socket

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from rfid_middleware.database.repositories.item_master import ItemMasterRepository
from rfid_middleware.database.schemas import ItemMasterCreate
from rfid_middleware.pipeline.base import EnrichmentData
from rfid_middleware.pipeline.engine import PipelineEngine
from rfid_middleware.pipeline.stages.dedup import DeduplicationStage, DedupConfig
from rfid_middleware.pipeline.stages.enrichment import EnrichmentConfig, EnrichmentStage
from rfid_middleware.pipeline.stages.filtering import (
    EpcPatternRule,
    FilterConfig,
    FilteringStage,
)
from tests.conftest import CollectingStage
from tests.helpers import make_event

pytestmark = pytest.mark.integration

# ---------------------------------------------------------------------------
# Infrastructure availability check
# ---------------------------------------------------------------------------

_DB_HOST = "localhost"
_DB_PORT = 5432
_TEST_DB_URL = (
    "postgresql+asyncpg://rfid:rfid_dev_password@localhost:5432/rfid_middleware"
)


def _database_reachable() -> bool:
    try:
        with socket.create_connection((_DB_HOST, _DB_PORT), timeout=2):
            return True
    except OSError:
        return False


if not _database_reachable():
    pytest.skip(
        "TimescaleDB not available at localhost:5432", allow_module_level=True
    )


# ---------------------------------------------------------------------------
# Database fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
async def db_engine():
    engine = create_async_engine(_TEST_DB_URL, echo=False)
    yield engine
    await engine.dispose()


@pytest.fixture(scope="module")
def db_session_factory(db_engine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(db_engine, class_=AsyncSession, expire_on_commit=False)


@pytest.fixture(autouse=True)
async def clean_item_master(db_session_factory: async_sessionmaker[AsyncSession]) -> None:
    """Truncate item_master before each test for a clean slate."""
    async with db_session_factory() as session:
        await session.execute(text("TRUNCATE TABLE item_master RESTART IDENTITY CASCADE"))
        await session.commit()
    yield


@pytest.fixture
def repo(db_session_factory: async_sessionmaker[AsyncSession]) -> ItemMasterRepository:
    return ItemMasterRepository(db_session_factory)


# ---------------------------------------------------------------------------
# Test EPCs
# ---------------------------------------------------------------------------

# 5 EPCs that will be pre-inserted into the item master (known)
_KNOWN_EPCS = [
    "E280117000000001AABBCCDD",
    "E280117000000002AABBCCDD",
    "E280117000000003AABBCCDD",
    "E280117000000004AABBCCDD",
    "E280117000000005AABBCCDD",
]

# 5 EPCs that will NOT be in the item master (unknown)
_UNKNOWN_EPCS = [
    "F100117000000001AABBCCDD",
    "F100117000000002AABBCCDD",
    "F100117000000003AABBCCDD",
    "F100117000000004AABBCCDD",
    "F100117000000005AABBCCDD",
]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


async def _seed_known_epcs(
    repo: ItemMasterRepository, epcs: list[str]
) -> None:
    """Insert the given EPCs into the item master with test data."""
    for i, epc in enumerate(epcs):
        await repo.create(
            ItemMasterCreate(
                epc=epc,
                sku=f"SKU-{i + 1:03d}",
                product_name=f"Test Product {i + 1}",
                category="test-category",
                location=f"Shelf {i + 1}",
            )
        )


# ---------------------------------------------------------------------------
# Test 1: Full pipeline with enrichment — known vs unknown EPCs
# ---------------------------------------------------------------------------


@pytest.mark.integration
async def test_full_pipeline_enrichment_known_epcs_enriched(
    repo: ItemMasterRepository,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Events whose EPCs are in the item master receive enrichment data.

    Pipeline: dedup → filter (pass-all) → enrichment (pass mode) → collecting.

    We drive the pipeline directly with TagReadEvent objects (no MQTT),
    using 5 known EPCs (pre-inserted) and 5 unknown EPCs.

    Assertions:
    - Events with known EPCs have non-None enrichment with correct SKU.
    - Events with unknown EPCs have None enrichment (pass mode).
    - All 10 events reach the collecting stage.
    """
    await _seed_known_epcs(repo, _KNOWN_EPCS)

    collecting = CollectingStage()
    enrichment = EnrichmentStage(
        config=EnrichmentConfig(
            unknown_epc_action="pass",
            preload_on_start=True,
        ),
        repository=repo,
    )
    engine = PipelineEngine(stages=[enrichment, collecting])
    await engine.start()

    try:
        # Create 10 events: 5 known + 5 unknown
        events = [make_event(epc=epc) for epc in _KNOWN_EPCS + _UNKNOWN_EPCS]
        await engine.process(events)
    finally:
        await engine.stop()

    assert len(collecting.events) == 10, (
        f"All 10 events should reach collecting; got {len(collecting.events)}"
    )

    enriched_epcs = {e.epc for e in collecting.events if e.enrichment is not None}
    unenriched_epcs = {e.epc for e in collecting.events if e.enrichment is None}

    assert enriched_epcs == set(_KNOWN_EPCS), (
        f"Expected all known EPCs to be enriched. "
        f"Enriched: {enriched_epcs} vs expected: {set(_KNOWN_EPCS)}"
    )
    assert unenriched_epcs == set(_UNKNOWN_EPCS), (
        f"Expected all unknown EPCs to have None enrichment. "
        f"Got: {unenriched_epcs}"
    )


@pytest.mark.integration
async def test_full_pipeline_enrichment_data_is_correct(
    repo: ItemMasterRepository,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Enriched events carry the correct SKU and product_name from the database."""
    await _seed_known_epcs(repo, _KNOWN_EPCS[:3])

    collecting = CollectingStage()
    enrichment = EnrichmentStage(
        config=EnrichmentConfig(preload_on_start=True),
        repository=repo,
    )
    engine = PipelineEngine(stages=[enrichment, collecting])
    await engine.start()

    try:
        events = [make_event(epc=epc) for epc in _KNOWN_EPCS[:3]]
        await engine.process(events)
    finally:
        await engine.stop()

    assert len(collecting.events) == 3
    for i, event in enumerate(collecting.events):
        assert event.enrichment is not None
        assert isinstance(event.enrichment, EnrichmentData)
        assert event.enrichment.sku == f"SKU-{i + 1:03d}"
        assert event.enrichment.product_name == f"Test Product {i + 1}"
        assert event.enrichment.category == "test-category"
        assert event.enrichment.location == f"Shelf {i + 1}"
        assert event.enrichment.matched is True


@pytest.mark.integration
async def test_full_pipeline_filter_mode_drops_unknown_epcs(
    repo: ItemMasterRepository,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """In filter mode, events with unknown EPCs are dropped by the enrichment stage."""
    await _seed_known_epcs(repo, _KNOWN_EPCS[:3])

    collecting = CollectingStage()
    enrichment = EnrichmentStage(
        config=EnrichmentConfig(
            unknown_epc_action="filter",
            preload_on_start=True,
        ),
        repository=repo,
    )
    engine = PipelineEngine(stages=[enrichment, collecting])
    await engine.start()

    try:
        known_events = [make_event(epc=epc) for epc in _KNOWN_EPCS[:3]]
        unknown_events = [make_event(epc=epc) for epc in _UNKNOWN_EPCS[:2]]
        await engine.process(known_events + unknown_events)
    finally:
        await engine.stop()

    # Only the 3 known events should reach collecting; 2 unknown were dropped
    assert len(collecting.events) == 3
    for event in collecting.events:
        assert event.epc in _KNOWN_EPCS
        assert event.enrichment is not None


# ---------------------------------------------------------------------------
# Test 2: Full pipeline with dedup + filter + enrichment
# ---------------------------------------------------------------------------


@pytest.mark.integration
async def test_enrichment_after_dedup_and_filter(
    repo: ItemMasterRepository,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Enrichment stage correctly processes events that have passed dedup and filtering.

    Pipeline: dedup (short window) → EPC filter (^E280) → enrichment → collecting.
    Only E280-prefixed EPCs reach the enrichment stage.
    """
    # Pre-insert: 2 E280 EPCs (will pass filter + be enriched)
    # and 2 F100 EPCs (will be blocked by the filter)
    e280_epcs = _KNOWN_EPCS[:2]
    for epc in e280_epcs:
        await repo.create(ItemMasterCreate(epc=epc, sku=f"SKU-{epc[:8]}"))

    collecting = CollectingStage()
    dedup = DeduplicationStage(DedupConfig(window_seconds=0.1))
    filt = FilteringStage(FilterConfig(rules=[EpcPatternRule(pattern="^E280")]))
    enrichment = EnrichmentStage(
        config=EnrichmentConfig(unknown_epc_action="pass", preload_on_start=True),
        repository=repo,
    )
    engine = PipelineEngine(stages=[dedup, filt, enrichment, collecting])
    await engine.start()

    try:
        # E280 EPCs (known, should be enriched)
        e280_events = [make_event(epc=epc) for epc in e280_epcs]
        # F100 EPCs (should be blocked by filter)
        f100_events = [make_event(epc=epc) for epc in _UNKNOWN_EPCS[:2]]
        await engine.process(e280_events + f100_events)
    finally:
        await engine.stop()

    # Only E280 events should reach collecting
    assert len(collecting.events) == 2
    for event in collecting.events:
        assert event.epc.startswith("E280")
        assert event.enrichment is not None


# ---------------------------------------------------------------------------
# Test 3: Cache refresh picks up new items
# ---------------------------------------------------------------------------


@pytest.mark.integration
async def test_cache_refresh_picks_up_new_items(
    repo: ItemMasterRepository,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """After new items are inserted, a manual cache refresh makes them available.

    Start with 3 EPCs in the item master. Verify 3 events are enriched.
    Insert 2 more EPCs. Trigger cache refresh. Verify 5 events are now enriched.
    """
    initial_epcs = _KNOWN_EPCS[:3]
    additional_epcs = _KNOWN_EPCS[3:5]

    await _seed_known_epcs(repo, initial_epcs)

    enrichment = EnrichmentStage(
        config=EnrichmentConfig(
            unknown_epc_action="pass",
            preload_on_start=True,
            cache_refresh_interval_seconds=60.0,  # disable auto-refresh during test
        ),
        repository=repo,
    )
    collecting = CollectingStage()
    engine = PipelineEngine(stages=[enrichment, collecting])
    await engine.start()

    try:
        # --- Phase 1: Process events with initial 3 EPCs + 2 additional (not in DB yet) ---
        all_events = [make_event(epc=epc) for epc in _KNOWN_EPCS[:5]]
        await engine.process(all_events)

        enriched_after_phase1 = sum(
            1 for e in collecting.events if e.enrichment is not None
        )
        not_found_after_phase1 = sum(
            1 for e in collecting.events if e.enrichment is None
        )
        assert enriched_after_phase1 == 3, (
            f"Expected 3 enriched events initially; got {enriched_after_phase1}"
        )
        assert not_found_after_phase1 == 2, (
            f"Expected 2 not-found events initially; got {not_found_after_phase1}"
        )

        # --- Insert 2 more EPCs into the database ---
        await _seed_known_epcs(repo, additional_epcs)

        # --- Trigger manual cache refresh ---
        await enrichment._refresh_cache()

        assert enrichment._cache_size == 5, (
            f"Cache should have 5 entries after refresh; got {enrichment._cache_size}"
        )

        # --- Phase 2: Process the same events again after refresh ---
        collecting.events.clear()
        await engine.process([make_event(epc=epc) for epc in _KNOWN_EPCS[:5]])

        enriched_after_phase2 = sum(
            1 for e in collecting.events if e.enrichment is not None
        )
        assert enriched_after_phase2 == 5, (
            f"Expected all 5 events enriched after refresh; got {enriched_after_phase2}"
        )

    finally:
        await engine.stop()


@pytest.mark.integration
async def test_background_refresh_loop_updates_cache(
    repo: ItemMasterRepository,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The background refresh loop automatically picks up new database items.

    We use a short refresh interval (0.1 s) so the test doesn't need to wait long.
    """
    initial_epcs = _KNOWN_EPCS[:2]
    await _seed_known_epcs(repo, initial_epcs)

    enrichment = EnrichmentStage(
        config=EnrichmentConfig(
            unknown_epc_action="pass",
            preload_on_start=True,
            cache_refresh_interval_seconds=0.1,  # very short interval for testing
        ),
        repository=repo,
    )
    engine = PipelineEngine(stages=[enrichment])
    await engine.start()

    try:
        assert enrichment._cache_size == 2

        # Insert 3 more EPCs
        await _seed_known_epcs(repo, _KNOWN_EPCS[2:5])

        # Wait for the background loop to fire at least once
        await asyncio.sleep(0.4)

        # Cache should now have all 5 items
        assert enrichment._cache_size == 5, (
            f"Expected 5 items in cache after background refresh; "
            f"got {enrichment._cache_size}"
        )

    finally:
        await engine.stop()


# ---------------------------------------------------------------------------
# Test 4: Stats accuracy across mixed pipeline runs
# ---------------------------------------------------------------------------


@pytest.mark.integration
async def test_enrichment_stats_accuracy(
    repo: ItemMasterRepository,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """EnrichmentStage stats accurately reflect the number of enriched and unknown events."""
    await _seed_known_epcs(repo, _KNOWN_EPCS[:3])  # 3 known EPCs

    enrichment = EnrichmentStage(
        config=EnrichmentConfig(unknown_epc_action="pass", preload_on_start=True),
        repository=repo,
    )
    engine = PipelineEngine(stages=[enrichment])
    await engine.start()

    try:
        # 3 known + 4 unknown = 7 total events
        events = (
            [make_event(epc=epc) for epc in _KNOWN_EPCS[:3]]
            + [make_event(epc=epc) for epc in _UNKNOWN_EPCS[:4]]
        )
        await engine.process(events)

        stats = enrichment.get_stats()
        assert stats["received"] == 7
        assert stats["enriched"] == 3
        assert stats["not_found"] == 4
        assert stats["filtered"] == 0
    finally:
        await engine.stop()
