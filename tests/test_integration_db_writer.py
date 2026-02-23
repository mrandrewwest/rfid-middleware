"""Integration tests for DatabaseWriterStage with a real TimescaleDB.

These tests drive the pipeline directly (no MQTT/Mosquitto required) to verify
that processed events are actually persisted to the tag_read_records hypertable.

Requires a running TimescaleDB instance at localhost:5432 with migrations applied.

Start the Docker stack first:
    .\\scripts\\start.ps1

Run with:
    pytest -m integration tests/test_integration_db_writer.py
"""

from __future__ import annotations

import asyncio
import socket
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from rfid_middleware.database.repositories.item_master import ItemMasterRepository
from rfid_middleware.database.repositories.tag_reads import TagReadRepository
from rfid_middleware.database.schemas import ItemMasterCreate
from rfid_middleware.pipeline.base import EnrichmentData
from rfid_middleware.pipeline.engine import PipelineEngine
from rfid_middleware.pipeline.stages.db_writer import DatabaseWriterStage, DbWriterConfig
from rfid_middleware.pipeline.stages.enrichment import EnrichmentConfig, EnrichmentStage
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
# Module-scoped engine and session factory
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
async def clean_tables(db_session_factory: async_sessionmaker[AsyncSession]) -> None:
    """Truncate both tables before each test."""
    async with db_session_factory() as session:
        await session.execute(text("TRUNCATE TABLE tag_read_records"))
        await session.execute(text("TRUNCATE TABLE item_master RESTART IDENTITY CASCADE"))
        await session.commit()
    yield


@pytest.fixture
def tag_read_repo(db_session_factory) -> TagReadRepository:
    return TagReadRepository(db_session_factory)


@pytest.fixture
def item_master_repo(db_session_factory) -> ItemMasterRepository:
    return ItemMasterRepository(db_session_factory)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_EPCS = [f"E280{i:020X}" for i in range(30)]


def _make_stage(
    tag_read_repo: TagReadRepository,
    *,
    batch_size: int = 10,
    flush_interval_seconds: float = 0.5,
    max_buffer_size: int = 1000,
) -> DatabaseWriterStage:
    return DatabaseWriterStage(
        config=DbWriterConfig(
            batch_size=batch_size,
            flush_interval_seconds=flush_interval_seconds,
            max_buffer_size=max_buffer_size,
        ),
        repository=tag_read_repo,
    )


# ---------------------------------------------------------------------------
# Full pipeline to database
# ---------------------------------------------------------------------------


class TestFullPipelineToDatabase:
    async def test_processed_events_appear_in_tag_read_records(
        self, tag_read_repo: TagReadRepository
    ) -> None:
        """Events pushed through the db_writer stage are persisted to the database."""
        stage = _make_stage(tag_read_repo)
        engine = PipelineEngine(stages=[stage])

        await engine.start()
        try:
            events = [make_event(epc=_EPCS[i]) for i in range(20)]
            await engine.process(events)
            # Wait for the flush cycle to complete.
            await asyncio.sleep(2.0)
        finally:
            await engine.stop()

        total = await tag_read_repo.count()
        assert total == 20

    async def test_all_required_fields_stored_correctly(
        self, tag_read_repo: TagReadRepository
    ) -> None:
        """Core fields from TagReadEvent are faithfully stored in the DB record."""
        stage = _make_stage(tag_read_repo)
        await stage.start()
        try:
            event = make_event(
                epc=_EPCS[0],
                reader_name="dock-reader-A",
                antenna_port=2,
                rssi=-61.5,
            )
            await stage.process([event])
            await asyncio.sleep(1.5)
        finally:
            await stage.stop()

        results = await tag_read_repo.query_by_epc(_EPCS[0])
        assert len(results) == 1
        rec = results[0]
        assert rec.epc == _EPCS[0]
        assert rec.reader_name == "dock-reader-A"
        assert rec.antenna_port == 2
        assert rec.rssi == -61.5
        assert rec.read_timestamp is not None

    async def test_multiple_readers_stored_independently(
        self, tag_read_repo: TagReadRepository
    ) -> None:
        """Events from multiple readers all land in the same table."""
        stage = _make_stage(tag_read_repo)
        await stage.start()
        try:
            reader_a_events = [
                make_event(epc=_EPCS[i], reader_name="reader-A") for i in range(10)
            ]
            reader_b_events = [
                make_event(epc=_EPCS[i], reader_name="reader-B") for i in range(10, 20)
            ]
            await stage.process(reader_a_events + reader_b_events)
            await asyncio.sleep(2.0)
        finally:
            await stage.stop()

        assert await tag_read_repo.count() == 20
        distinct_epcs = await tag_read_repo.get_distinct_epcs()
        assert len(distinct_epcs) == 20

    async def test_pipeline_stage_stats_match_database_count(
        self, tag_read_repo: TagReadRepository
    ) -> None:
        """_stats.written matches the row count in the database after all flushes."""
        stage = _make_stage(tag_read_repo)
        await stage.start()
        try:
            await stage.process([make_event(epc=_EPCS[i]) for i in range(15)])
            await asyncio.sleep(2.0)
        finally:
            await stage.stop()

        assert stage._stats.written == await tag_read_repo.count()


# ---------------------------------------------------------------------------
# Enrichment data persisted to DB
# ---------------------------------------------------------------------------


class TestEnrichmentDataPersisted:
    async def test_enrichment_fields_stored_in_denormalized_columns(
        self,
        tag_read_repo: TagReadRepository,
        item_master_repo: ItemMasterRepository,
    ) -> None:
        """sku, product_name, category, enrichment_data are written to the DB."""
        # Pre-populate item master for the EPCs we'll use.
        known_epcs = _EPCS[:5]
        for epc in known_epcs:
            await item_master_repo.create(
                ItemMasterCreate(
                    epc=epc,
                    sku=f"SKU-{epc[-4:]}",
                    product_name=f"Product for {epc[-4:]}",
                    category="test-category",
                )
            )

        # Build enrichment stage backed by the real item_master.
        enrichment_stage = EnrichmentStage(
            config=EnrichmentConfig(preload_on_start=True),
            repository=item_master_repo,
        )
        db_writer_stage = _make_stage(tag_read_repo)
        engine = PipelineEngine(stages=[enrichment_stage, db_writer_stage])

        await engine.start()
        try:
            events = [make_event(epc=epc) for epc in known_epcs]
            await engine.process(events)
            await asyncio.sleep(2.0)
        finally:
            await engine.stop()

        # Verify enrichment fields persisted for each EPC.
        for epc in known_epcs:
            results = await tag_read_repo.query_by_epc(epc)
            assert len(results) == 1, f"Expected 1 record for {epc}"
            rec = results[0]
            assert rec.sku == f"SKU-{epc[-4:]}"
            assert rec.product_name == f"Product for {epc[-4:]}"
            assert rec.category == "test-category"
            assert rec.enrichment_data is not None
            assert rec.enrichment_data["sku"] == f"SKU-{epc[-4:]}"

    async def test_unknown_epc_stored_with_null_enrichment_fields(
        self, tag_read_repo: TagReadRepository, item_master_repo: ItemMasterRepository
    ) -> None:
        """Events for EPCs not in item_master have null denormalized enrichment fields."""
        enrichment_stage = EnrichmentStage(
            config=EnrichmentConfig(preload_on_start=True, unknown_epc_action="pass"),
            repository=item_master_repo,
        )
        db_writer_stage = _make_stage(tag_read_repo)
        engine = PipelineEngine(stages=[enrichment_stage, db_writer_stage])

        await engine.start()
        try:
            await engine.process([make_event(epc=_EPCS[0])])
            await asyncio.sleep(1.5)
        finally:
            await engine.stop()

        results = await tag_read_repo.query_by_epc(_EPCS[0])
        assert len(results) == 1
        rec = results[0]
        assert rec.sku is None
        assert rec.product_name is None
        assert rec.category is None
        assert rec.enrichment_data is None


# ---------------------------------------------------------------------------
# High-volume stress test
# ---------------------------------------------------------------------------


class TestHighVolumeStress:
    async def test_high_volume_events_all_persisted_without_drops(
        self, tag_read_repo: TagReadRepository
    ) -> None:
        """500 events processed rapidly are all written; no events dropped."""
        stage = DatabaseWriterStage(
            config=DbWriterConfig(
                batch_size=50,
                flush_interval_seconds=0.5,
                max_buffer_size=2000,
                retry_attempts=3,
            ),
            repository=tag_read_repo,
        )
        event_count = 500
        await stage.start()
        try:
            # Push events in batches to simulate a bursty pipeline.
            for i in range(0, event_count, 50):
                batch = [
                    make_event(epc=_EPCS[j % len(_EPCS)]) for j in range(i, i + 50)
                ]
                await stage.process(batch)
            # Allow enough time for all flushes to complete.
            await asyncio.sleep(5.0)
        finally:
            await stage.stop()

        assert stage._stats.dropped == 0
        assert stage._stats.written == event_count
        # Confirm the database row count matches.
        db_count = await tag_read_repo.count()
        assert db_count == event_count

    async def test_graceful_shutdown_flushes_all_buffered_events(
        self, tag_read_repo: TagReadRepository
    ) -> None:
        """All events in the buffer are flushed during graceful stop()."""
        stage = _make_stage(tag_read_repo, flush_interval_seconds=60.0)  # won't auto-flush

        await stage.start()
        n = 37
        # Fill buffer without letting the flush loop trigger.
        await stage.process([make_event(epc=_EPCS[i % len(_EPCS)]) for i in range(n)])
        # stop() must drain the buffer.
        await stage.stop()

        assert stage._stats.written == n
        assert await tag_read_repo.count() == n

    async def test_back_pressure_buffer_usage_tracked(
        self, tag_read_repo: TagReadRepository
    ) -> None:
        """Buffer utilization gauge reflects buffered event count."""
        stage = DatabaseWriterStage(
            config=DbWriterConfig(
                batch_size=10,
                flush_interval_seconds=60.0,  # disable auto-flush during check
                max_buffer_size=100,
            ),
            repository=tag_read_repo,
        )

        # Fill 25 events before starting the flush loop.
        template_record = __import__(
            "rfid_middleware.database.schemas", fromlist=["TagReadCreate"]
        ).TagReadCreate.from_tag_read_event(make_event())
        for _ in range(25):
            stage._buffer.put_nowait(template_record)

        usage = stage.get_buffer_usage()
        assert usage["size"] == 25
        assert usage["max_size"] == 100
        assert abs(usage["utilization"] - 0.25) < 1e-9

        # Start and stop so the drain runs cleanly.
        await stage.start()
        await stage.stop()

        assert stage._stats.written == 25
