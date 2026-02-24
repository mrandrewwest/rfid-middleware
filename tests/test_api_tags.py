"""Tests for GET /api/v1/tags endpoints.

Unit tests exercise the in-memory aggregation stage (no DB).
Integration tests (marked integration) cover endpoints that read from TimescaleDB.
"""

from __future__ import annotations

import socket
from datetime import datetime, timedelta, timezone

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from rfid_middleware.api.app import create_app
from rfid_middleware.api.dependencies import (
    get_item_master_repo,
    get_tag_read_repo,
    get_zone_event_repo,
)
from rfid_middleware.database.schemas import TagReadCreate
from rfid_middleware.pipeline.engine import PipelineEngine
from rfid_middleware.pipeline.stages.aggregation.stage import (
    AggregationConfig,
    AggregationStage,
)

_TEST_DB_URL = "postgresql+asyncpg://rfid:rfid_dev_password@localhost:5432/rfid_middleware"

_ZONE_CFGS = [
    {"name": "zone-a", "zone_type": "floor", "description": "Zone A"},
    {"name": "zone-b", "zone_type": "dock", "description": "Zone B"},
]


def _db_available() -> bool:
    try:
        s = socket.create_connection(("localhost", 5432), timeout=2)
        s.close()
        return True
    except OSError:
        return False


# ---------------------------------------------------------------------------
# Unit-test fixtures (no DB required)
# ---------------------------------------------------------------------------


@pytest.fixture
def agg_stage():
    stage = AggregationStage(config=AggregationConfig(zones=_ZONE_CFGS))
    stage.name = "aggregation"
    return stage


@pytest.fixture
def engine(agg_stage):
    return PipelineEngine(stages=[agg_stage])


@pytest.fixture
def app(engine):
    _app = create_app()
    _app.state.pipeline = engine
    return _app


@pytest.fixture
async def client(app):
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac


def _seed_tags(agg_stage: AggregationStage, zone: str, n: int, base: int = 0) -> list[str]:
    """Populate the tag state store with *n* tags in *zone*; return EPC list."""
    now = datetime.now(timezone.utc)
    epcs = [f"E280{base + i:020d}" for i in range(n)]
    for epc in epcs:
        agg_stage.tag_state_store.update_or_create(epc, zone, now, -50.0)
    return epcs


# ---------------------------------------------------------------------------
# GET /api/v1/tags — list all tracked tags
# ---------------------------------------------------------------------------


async def test_list_tags_returns_all(client, agg_stage):
    """Mock 20 tags; assert all 20 returned in response."""
    _seed_tags(agg_stage, "zone-a", 10, base=0)
    _seed_tags(agg_stage, "zone-b", 10, base=10)

    resp = await client.get("/api/v1/tags")
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 20
    assert len(body["items"]) == 20


async def test_list_tags_filter_by_zone(client, agg_stage):
    """Filter by zone returns only tags in that zone."""
    _seed_tags(agg_stage, "zone-a", 5)
    _seed_tags(agg_stage, "zone-b", 3, base=100)

    resp = await client.get("/api/v1/tags", params={"zone": "zone-a"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 5
    assert all(item["zone"] == "zone-a" for item in body["items"])


async def test_list_tags_filter_by_epc_prefix(client, agg_stage):
    """Filter by epc_prefix returns only tags whose EPC starts with the prefix."""
    now = datetime.now(timezone.utc)
    agg_stage.tag_state_store.update_or_create("E280AABB00000001", "zone-a", now, -50.0)
    agg_stage.tag_state_store.update_or_create("E280AABB00000002", "zone-a", now, -50.0)
    agg_stage.tag_state_store.update_or_create("F100CCDD00000001", "zone-b", now, -50.0)

    resp = await client.get("/api/v1/tags", params={"epc_prefix": "E280AABB"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 2
    assert all(item["epc"].startswith("E280AABB") for item in body["items"])


async def test_list_tags_pagination(client, agg_stage):
    """Pagination trims result to requested page."""
    _seed_tags(agg_stage, "zone-a", 15)

    resp = await client.get("/api/v1/tags", params={"skip": 10, "limit": 5})
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 15
    assert len(body["items"]) == 5
    assert body["has_more"] is False


async def test_list_tags_503_no_pipeline(app):
    """Missing pipeline → HTTP 503."""
    del app.state.pipeline
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        resp = await c.get("/api/v1/tags")
    assert resp.status_code == 503


# ---------------------------------------------------------------------------
# GET /api/v1/tags/search — search item master + state store
# ---------------------------------------------------------------------------


@pytest.mark.integration
class TestTagsSearchIntegration:
    """Integration tests for /tags/search (requires DB for item master)."""

    @pytest.fixture(scope="class")
    def db_engine(self):
        if not _db_available():
            pytest.skip("TimescaleDB not reachable at localhost:5432")
        return create_async_engine(_TEST_DB_URL)

    @pytest.fixture(scope="class")
    def session_factory(self, db_engine):
        return async_sessionmaker(db_engine, expire_on_commit=False)

    @pytest.fixture(autouse=True)
    async def cleanup(self, session_factory):
        yield
        async with session_factory() as session:
            await session.execute(
                text("TRUNCATE TABLE item_master RESTART IDENTITY CASCADE")
            )
            await session.commit()

    @pytest.fixture
    def search_app(self, session_factory, agg_stage):
        from rfid_middleware.database.repositories.item_master import ItemMasterRepository

        _app = create_app()
        _app.state.pipeline = PipelineEngine(stages=[agg_stage])
        repo = ItemMasterRepository(session_factory)
        _app.dependency_overrides[get_item_master_repo] = lambda: repo
        return _app

    @pytest.fixture
    async def search_client(self, search_app):
        transport = ASGITransport(app=search_app)
        async with AsyncClient(transport=transport, base_url="http://test") as ac:
            yield ac

    @pytest.fixture
    def item_repo(self, session_factory):
        from rfid_middleware.database.repositories.item_master import ItemMasterRepository

        return ItemMasterRepository(session_factory)

    async def test_search_finds_item_master_match(
        self, search_client, item_repo, agg_stage
    ):
        """Seed item master with 'widget' product; search finds it."""
        from rfid_middleware.database.schemas import ItemMasterCreate

        epc = "E28000000000000000000001"
        await item_repo.create(
            ItemMasterCreate(
                epc=epc,
                sku="WIDGET-001",
                product_name="Red Widget",
                category="Widgets",
            )
        )

        resp = await search_client.get("/api/v1/tags/search", params={"q": "widget"})
        assert resp.status_code == 200
        body = resp.json()
        assert body["total"] >= 1
        epcs = [item["epc"] for item in body["items"]]
        assert epc in epcs

    async def test_search_finds_live_state_match(self, search_client, agg_stage):
        """Tags in the live state store are included in search results."""
        epc = "E280SEARCH0000000000000"
        agg_stage.tag_state_store.update_or_create(
            epc, "zone-a", datetime.now(timezone.utc), -50.0
        )

        resp = await search_client.get(
            "/api/v1/tags/search", params={"q": "E280SEARCH"}
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["total"] >= 1
        assert any(item["epc"] == epc for item in body["items"])

    async def test_search_deduplicates_epcs(self, search_client, item_repo, agg_stage):
        """A tag in both DB and live state appears only once."""
        from rfid_middleware.database.schemas import ItemMasterCreate

        epc = "E28000000000000000000002"
        await item_repo.create(ItemMasterCreate(epc=epc, sku="DUP-SKU"))
        agg_stage.tag_state_store.update_or_create(
            epc, "zone-a", datetime.now(timezone.utc), -50.0
        )

        resp = await search_client.get("/api/v1/tags/search", params={"q": epc[:10]})
        assert resp.status_code == 200
        body = resp.json()
        returned_epcs = [item["epc"] for item in body["items"]]
        assert returned_epcs.count(epc) == 1


# ---------------------------------------------------------------------------
# GET /api/v1/tags/{epc}
# ---------------------------------------------------------------------------


@pytest.mark.integration
class TestGetTagIntegration:
    """Integration tests for /tags/{epc} (requires DB)."""

    @pytest.fixture(scope="class")
    def db_engine(self):
        if not _db_available():
            pytest.skip("TimescaleDB not reachable at localhost:5432")
        return create_async_engine(_TEST_DB_URL)

    @pytest.fixture(scope="class")
    def session_factory(self, db_engine):
        return async_sessionmaker(db_engine, expire_on_commit=False)

    @pytest.fixture(autouse=True)
    async def cleanup(self, session_factory):
        yield
        async with session_factory() as session:
            await session.execute(text("TRUNCATE TABLE tag_read_records"))
            await session.execute(text("TRUNCATE TABLE zone_events"))
            await session.commit()

    @pytest.fixture
    def tag_app(self, session_factory, agg_stage):
        from rfid_middleware.database.repositories.tag_reads import TagReadRepository
        from rfid_middleware.database.repositories.zone_events import ZoneEventRepository

        _app = create_app()
        _app.state.pipeline = PipelineEngine(stages=[agg_stage])
        _app.dependency_overrides[get_tag_read_repo] = lambda: TagReadRepository(
            session_factory
        )
        _app.dependency_overrides[get_zone_event_repo] = lambda: ZoneEventRepository(
            session_factory
        )
        return _app

    @pytest.fixture
    async def tag_client(self, tag_app):
        transport = ASGITransport(app=tag_app)
        async with AsyncClient(transport=transport, base_url="http://test") as ac:
            yield ac

    @pytest.fixture
    def read_repo(self, session_factory):
        from rfid_middleware.database.repositories.tag_reads import TagReadRepository

        return TagReadRepository(session_factory)

    @pytest.fixture
    def zone_repo(self, session_factory):
        from rfid_middleware.database.repositories.zone_events import ZoneEventRepository

        return ZoneEventRepository(session_factory)

    async def test_get_tag_combines_live_state_and_db(
        self, tag_client, agg_stage, read_repo
    ):
        """GET /{epc} combines live state (zone) with DB history (recent reads)."""
        epc = "E28000000000000000000001"
        now = datetime.now(timezone.utc)
        agg_stage.tag_state_store.update_or_create(epc, "zone-a", now, -50.0)

        await read_repo.bulk_insert(
            [
                TagReadCreate(
                    epc=epc,
                    tid=None,
                    reader_name="r1",
                    antenna_port=1,
                    rssi=-50.0,
                    phase_angle=None,
                    frequency=None,
                    read_timestamp=now - timedelta(minutes=5),
                    zone="zone-a",
                    sku=None,
                    product_name=None,
                    category=None,
                    enrichment_data=None,
                )
            ]
        )

        resp = await tag_client.get(f"/api/v1/tags/{epc}")
        assert resp.status_code == 200
        body = resp.json()
        assert body["epc"] == epc
        assert body["current_zone"] == "zone-a"
        assert len(body["recent_reads"]) == 1

    async def test_get_tag_not_found(self, tag_client):
        """Unknown EPC returns HTTP 404."""
        resp = await tag_client.get("/api/v1/tags/FFFFFFFFFFFFFFFFFFFFFFFF")
        assert resp.status_code == 404

    async def test_get_tag_epc_normalised_to_uppercase(
        self, tag_client, agg_stage, read_repo
    ):
        """Lowercase EPC in URL is normalised to uppercase before lookup."""
        epc_upper = "E28000000000000000000002"
        now = datetime.now(timezone.utc)
        agg_stage.tag_state_store.update_or_create(epc_upper, "zone-b", now, -55.0)

        resp = await tag_client.get(f"/api/v1/tags/{epc_upper.lower()}")
        assert resp.status_code == 200
        body = resp.json()
        assert body["epc"] == epc_upper

    async def test_get_tag_reads(self, tag_client, read_repo):
        """GET /{epc}/reads returns the read history from DB."""
        epc = "E28000000000000000000003"
        now = datetime.now(timezone.utc)
        records = [
            TagReadCreate(
                epc=epc,
                tid=None,
                reader_name="r1",
                antenna_port=1,
                rssi=-50.0,
                phase_angle=None,
                frequency=None,
                read_timestamp=now - timedelta(minutes=i),
                zone=None,
                sku=None,
                product_name=None,
                category=None,
                enrichment_data=None,
            )
            for i in range(3)
        ]
        await read_repo.bulk_insert(records)

        resp = await tag_client.get(f"/api/v1/tags/{epc}/reads")
        assert resp.status_code == 200
        body = resp.json()
        assert body["total"] == 3
        assert all(item["epc"] == epc for item in body["items"])

    async def test_get_tag_events(self, tag_client, zone_repo):
        """GET /{epc}/events returns zone event history from DB."""
        epc = "E28000000000000000000004"
        now = datetime.now(timezone.utc)
        await zone_repo.bulk_insert_raw(
            [
                {
                    "event_type": "zone_entry",
                    "epc": epc,
                    "zone": "zone-a",
                    "from_zone": None,
                    "to_zone": "zone-a",
                    "dwell_seconds": None,
                    "read_count": 1,
                    "rssi": -50.0,
                    "reader_name": "r1",
                    "antenna_port": 1,
                    "enrichment_data": None,
                    "timestamp": now - timedelta(minutes=10),
                }
            ]
        )

        resp = await tag_client.get(f"/api/v1/tags/{epc}/events")
        assert resp.status_code == 200
        body = resp.json()
        assert body["total"] == 1
        assert body["items"][0]["epc"] == epc
        assert body["items"][0]["event_type"] == "zone_entry"
