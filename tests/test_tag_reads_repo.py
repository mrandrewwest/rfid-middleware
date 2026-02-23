"""Integration tests for TagReadRepository.

Requires a running TimescaleDB / PostgreSQL instance at localhost:5432.
Migrations must have been applied (alembic upgrade head) before running.

Start the Docker stack first:
    .\\scripts\\start.ps1

Run with:
    pytest -m integration tests/test_tag_reads_repo.py
"""

from __future__ import annotations

import socket
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from rfid_middleware.database.repositories.tag_reads import TagReadRepository
from rfid_middleware.database.schemas import TagReadCreate

pytestmark = pytest.mark.integration

# ---------------------------------------------------------------------------
# Infrastructure check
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
# Fixtures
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
async def clean_tag_reads(db_session_factory: async_sessionmaker[AsyncSession]) -> None:
    """Truncate tag_read_records before each test for a clean slate."""
    async with db_session_factory() as session:
        await session.execute(text("TRUNCATE TABLE tag_read_records"))
        await session.commit()
    yield


@pytest.fixture
def repo(db_session_factory: async_sessionmaker[AsyncSession]) -> TagReadRepository:
    return TagReadRepository(db_session_factory)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_DEFAULT_EPC = "E28011700000021519A04BC8"

# Pool of stable 24-char hex EPCs for parameterised tests.
_EPCS = [f"E280{i:020X}" for i in range(20)]


def _make(
    epc: str = _DEFAULT_EPC,
    reader_name: str = "test-reader",
    antenna_port: int = 1,
    rssi: float = -50.0,
    timestamp: datetime | None = None,
    zone: str | None = None,
    sku: str | None = None,
    product_name: str | None = None,
    category: str | None = None,
) -> TagReadCreate:
    """Build a minimal TagReadCreate for inserting test records."""
    return TagReadCreate(
        epc=epc,
        reader_name=reader_name,
        antenna_port=antenna_port,
        rssi=rssi,
        read_timestamp=timestamp or datetime.now(timezone.utc),
        zone=zone,
        sku=sku,
        product_name=product_name,
        category=category,
    )


# ---------------------------------------------------------------------------
# Bulk insert
# ---------------------------------------------------------------------------


class TestBulkInsert:
    async def test_bulk_insert_100_records(self, repo: TagReadRepository) -> None:
        records = [_make(epc=_EPCS[i % 20]) for i in range(100)]
        count = await repo.bulk_insert(records)
        assert count == 100
        assert await repo.count() == 100

    async def test_bulk_insert_empty_list_returns_zero(self, repo: TagReadRepository) -> None:
        result = await repo.bulk_insert([])
        assert result == 0
        assert await repo.count() == 0

    async def test_bulk_insert_returns_record_count(self, repo: TagReadRepository) -> None:
        records = [_make() for _ in range(7)]
        result = await repo.bulk_insert(records)
        assert result == 7


# ---------------------------------------------------------------------------
# Insert single
# ---------------------------------------------------------------------------


class TestInsertSingle:
    async def test_insert_single_returns_orm_object_with_server_fields(
        self, repo: TagReadRepository
    ) -> None:
        record = _make(epc=_DEFAULT_EPC, reader_name="unit-test-reader", rssi=-42.0)
        db_obj = await repo.insert_single(record)

        assert db_obj.id is not None
        assert db_obj.epc == _DEFAULT_EPC
        assert db_obj.reader_name == "unit-test-reader"
        assert db_obj.rssi == -42.0
        assert db_obj.pipeline_timestamp is not None

    async def test_insert_single_queryable_by_epc(self, repo: TagReadRepository) -> None:
        record = _make(epc="E280111111111111111111AA")
        await repo.insert_single(record)

        results = await repo.query_by_epc("E280111111111111111111AA")
        assert len(results) == 1
        assert results[0].epc == "E280111111111111111111AA"


# ---------------------------------------------------------------------------
# Query by EPC
# ---------------------------------------------------------------------------


class TestQueryByEpc:
    async def test_returns_all_reads_for_queried_epc(
        self, repo: TagReadRepository
    ) -> None:
        epc_a = _EPCS[0]
        epc_b = _EPCS[1]
        await repo.bulk_insert([_make(epc=epc_a) for _ in range(20)])
        await repo.bulk_insert([_make(epc=epc_b) for _ in range(10)])

        results = await repo.query_by_epc(epc_a, limit=50)
        assert len(results) == 20
        assert all(r.epc == epc_a for r in results)

    async def test_results_ordered_newest_first(self, repo: TagReadRepository) -> None:
        now = datetime.now(timezone.utc)
        epc = _EPCS[0]
        records = [_make(epc=epc, timestamp=now - timedelta(minutes=i)) for i in range(5)]
        await repo.bulk_insert(records)

        results = await repo.query_by_epc(epc, limit=10)
        timestamps = [r.read_timestamp for r in results]
        assert timestamps == sorted(timestamps, reverse=True)

    async def test_query_by_epc_with_since_filter(
        self, repo: TagReadRepository
    ) -> None:
        now = datetime.now(timezone.utc)
        epc = _EPCS[0]
        old_records = [_make(epc=epc, timestamp=now - timedelta(hours=5)) for _ in range(5)]
        mid_records = [_make(epc=epc, timestamp=now - timedelta(hours=2)) for _ in range(5)]
        recent_records = [_make(epc=epc, timestamp=now - timedelta(minutes=10)) for _ in range(5)]
        await repo.bulk_insert(old_records + mid_records + recent_records)

        since = now - timedelta(hours=3)
        results = await repo.query_by_epc(epc, since=since, limit=20)
        assert len(results) == 10  # mid + recent only
        assert all(r.read_timestamp >= since for r in results)

    async def test_query_by_epc_with_until_filter(
        self, repo: TagReadRepository
    ) -> None:
        now = datetime.now(timezone.utc)
        epc = _EPCS[0]
        old_records = [_make(epc=epc, timestamp=now - timedelta(hours=4)) for _ in range(5)]
        recent_records = [_make(epc=epc, timestamp=now - timedelta(minutes=5)) for _ in range(5)]
        await repo.bulk_insert(old_records + recent_records)

        until = now - timedelta(hours=2)
        results = await repo.query_by_epc(epc, until=until, limit=20)
        assert len(results) == 5
        assert all(r.read_timestamp <= until for r in results)

    async def test_query_by_epc_limit_respected(self, repo: TagReadRepository) -> None:
        epc = _EPCS[0]
        await repo.bulk_insert([_make(epc=epc) for _ in range(20)])

        results = await repo.query_by_epc(epc, limit=7)
        assert len(results) == 7

    async def test_query_unknown_epc_returns_empty_list(
        self, repo: TagReadRepository
    ) -> None:
        results = await repo.query_by_epc("E280NONEXISTENT00000000FF")
        assert results == []


# ---------------------------------------------------------------------------
# Query by zone
# ---------------------------------------------------------------------------


class TestQueryByZone:
    async def test_returns_only_records_for_queried_zone(
        self, repo: TagReadRepository
    ) -> None:
        records_a = [_make(zone="zone-alpha") for _ in range(10)]
        records_b = [_make(zone="zone-beta") for _ in range(5)]
        records_none = [_make(zone=None) for _ in range(3)]
        await repo.bulk_insert(records_a + records_b + records_none)

        results = await repo.query_by_zone("zone-alpha", limit=20)
        assert len(results) == 10
        assert all(r.zone == "zone-alpha" for r in results)

    async def test_query_by_zone_with_time_range(self, repo: TagReadRepository) -> None:
        now = datetime.now(timezone.utc)
        old = [_make(zone="dock", timestamp=now - timedelta(hours=5)) for _ in range(3)]
        fresh = [_make(zone="dock", timestamp=now - timedelta(minutes=5)) for _ in range(4)]
        await repo.bulk_insert(old + fresh)

        since = now - timedelta(hours=2)
        results = await repo.query_by_zone("dock", since=since, limit=10)
        assert len(results) == 4

    async def test_unknown_zone_returns_empty(self, repo: TagReadRepository) -> None:
        await repo.bulk_insert([_make(zone="zone-known")])
        assert await repo.query_by_zone("zone-unknown") == []


# ---------------------------------------------------------------------------
# Query recent
# ---------------------------------------------------------------------------


class TestQueryRecent:
    async def test_query_recent_default_returns_within_last_hour(
        self, repo: TagReadRepository
    ) -> None:
        now = datetime.now(timezone.utc)
        old = [_make(timestamp=now - timedelta(hours=2)) for _ in range(5)]
        fresh = [_make(timestamp=now - timedelta(minutes=10)) for _ in range(15)]
        await repo.bulk_insert(old + fresh)

        results = await repo.query_recent()
        assert len(results) == 15

    async def test_query_recent_respects_limit(self, repo: TagReadRepository) -> None:
        now = datetime.now(timezone.utc)
        await repo.bulk_insert(
            [_make(timestamp=now - timedelta(seconds=i)) for i in range(200)]
        )
        results = await repo.query_recent(limit=50)
        assert len(results) == 50

    async def test_query_recent_returns_newest_first(
        self, repo: TagReadRepository
    ) -> None:
        now = datetime.now(timezone.utc)
        records = [_make(timestamp=now - timedelta(minutes=i)) for i in range(5)]
        await repo.bulk_insert(records)

        results = await repo.query_recent(limit=10)
        timestamps = [r.read_timestamp for r in results]
        assert timestamps == sorted(timestamps, reverse=True)

    async def test_query_recent_with_explicit_since(
        self, repo: TagReadRepository
    ) -> None:
        now = datetime.now(timezone.utc)
        older = [_make(timestamp=now - timedelta(hours=3)) for _ in range(5)]
        fresh = [_make(timestamp=now - timedelta(minutes=5)) for _ in range(8)]
        await repo.bulk_insert(older + fresh)

        since = now - timedelta(hours=1)
        results = await repo.query_recent(limit=100, since=since)
        assert len(results) == 8


# ---------------------------------------------------------------------------
# Count
# ---------------------------------------------------------------------------


class TestCount:
    async def test_count_returns_total_records(self, repo: TagReadRepository) -> None:
        await repo.bulk_insert([_make() for _ in range(17)])
        assert await repo.count() == 17

    async def test_count_returns_zero_on_empty_table(
        self, repo: TagReadRepository
    ) -> None:
        assert await repo.count() == 0

    async def test_count_with_since_filter(self, repo: TagReadRepository) -> None:
        now = datetime.now(timezone.utc)
        old = [_make(timestamp=now - timedelta(hours=5)) for _ in range(5)]
        fresh = [_make(timestamp=now - timedelta(minutes=5)) for _ in range(8)]
        await repo.bulk_insert(old + fresh)

        since = now - timedelta(hours=2)
        assert await repo.count(since=since) == 8


# ---------------------------------------------------------------------------
# Count by zone
# ---------------------------------------------------------------------------


class TestCountByZone:
    async def test_count_by_zone_groups_correctly(
        self, repo: TagReadRepository
    ) -> None:
        await repo.bulk_insert(
            [_make(zone="zone-a") for _ in range(30)]
            + [_make(zone="zone-b") for _ in range(20)]
            + [_make(zone=None) for _ in range(10)]
        )
        counts = await repo.count_by_zone()
        assert counts == {"zone-a": 30, "zone-b": 20}
        # Null-zone reads are excluded from count_by_zone.
        assert None not in counts

    async def test_count_by_zone_empty_when_no_records(
        self, repo: TagReadRepository
    ) -> None:
        assert await repo.count_by_zone() == {}

    async def test_count_by_zone_with_since_filter(
        self, repo: TagReadRepository
    ) -> None:
        now = datetime.now(timezone.utc)
        old = [_make(zone="zone-a", timestamp=now - timedelta(hours=5)) for _ in range(5)]
        fresh = [_make(zone="zone-a", timestamp=now - timedelta(minutes=5)) for _ in range(8)]
        await repo.bulk_insert(old + fresh)

        since = now - timedelta(hours=2)
        counts = await repo.count_by_zone(since=since)
        assert counts == {"zone-a": 8}


# ---------------------------------------------------------------------------
# Get distinct EPCs
# ---------------------------------------------------------------------------


class TestGetDistinctEpcs:
    async def test_returns_all_unique_epcs(self, repo: TagReadRepository) -> None:
        unique_epcs = _EPCS[:15]
        # Insert 3 reads per EPC (all duplicates should be collapsed in the DISTINCT).
        records = [_make(epc=epc) for epc in unique_epcs for _ in range(3)]
        await repo.bulk_insert(records)

        result = await repo.get_distinct_epcs()
        assert len(result) == 15
        assert set(result) == set(unique_epcs)

    async def test_get_distinct_epcs_empty_on_empty_table(
        self, repo: TagReadRepository
    ) -> None:
        assert await repo.get_distinct_epcs() == []

    async def test_get_distinct_epcs_with_since_filter(
        self, repo: TagReadRepository
    ) -> None:
        now = datetime.now(timezone.utc)
        old_epcs = _EPCS[:5]
        new_epcs = _EPCS[5:10]
        old = [_make(epc=epc, timestamp=now - timedelta(hours=5)) for epc in old_epcs]
        fresh = [_make(epc=epc, timestamp=now - timedelta(minutes=5)) for epc in new_epcs]
        await repo.bulk_insert(old + fresh)

        since = now - timedelta(hours=2)
        result = await repo.get_distinct_epcs(since=since)
        assert set(result) == set(new_epcs)


# ---------------------------------------------------------------------------
# Delete older than (TimescaleDB drop_chunks)
# ---------------------------------------------------------------------------


class TestDeleteOlderThan:
    async def test_delete_older_than_removes_old_chunks(
        self, repo: TagReadRepository
    ) -> None:
        now = datetime.now(timezone.utc)
        # Old records — will fall in chunks entirely before the cutoff.
        old_records = [
            _make(timestamp=now - timedelta(days=5)) for _ in range(10)
        ]
        # Recent records — in current chunks, not dropped.
        recent_records = [
            _make(timestamp=now - timedelta(minutes=5)) for _ in range(10)
        ]
        await repo.bulk_insert(old_records + recent_records)
        assert await repo.count() == 20

        cutoff = now - timedelta(days=2)
        dropped_count = await repo.delete_older_than(cutoff)

        # The approximate count reflects pre-drop rows older than cutoff.
        assert dropped_count == 10
        # After drop_chunks, only recent records remain.
        remaining = await repo.count()
        assert remaining == 10

    async def test_delete_older_than_returns_zero_when_nothing_to_drop(
        self, repo: TagReadRepository
    ) -> None:
        now = datetime.now(timezone.utc)
        # Only very recent records — nothing qualifies for deletion.
        await repo.bulk_insert([_make(timestamp=now - timedelta(minutes=1)) for _ in range(5)])

        cutoff = now - timedelta(days=30)
        result = await repo.delete_older_than(cutoff)
        assert result == 0
        assert await repo.count() == 5

    async def test_delete_older_than_does_not_remove_boundary_records(
        self, repo: TagReadRepository
    ) -> None:
        """Records within the retention window are not affected."""
        now = datetime.now(timezone.utc)
        # Mix of old and borderline-recent records.
        very_old = [_make(timestamp=now - timedelta(days=10)) for _ in range(5)]
        just_inside = [_make(timestamp=now - timedelta(hours=1)) for _ in range(5)]
        await repo.bulk_insert(very_old + just_inside)

        cutoff = now - timedelta(days=2)
        await repo.delete_older_than(cutoff)

        # The 1-hour-old records are still within retention; they must survive.
        assert await repo.count() == 5
