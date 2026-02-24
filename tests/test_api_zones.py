"""Tests for GET /api/v1/zones endpoints.

Unit tests (no DB) test list and detail endpoints with a mocked pipeline.
Integration tests (marked integration, requires DB) test event history and analytics.
"""

from __future__ import annotations

import socket
from datetime import datetime, timedelta, timezone

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from rfid_middleware.api.app import create_app
from rfid_middleware.api.dependencies import get_zone_event_repo
from rfid_middleware.pipeline.engine import PipelineEngine
from rfid_middleware.pipeline.stages.aggregation.stage import (
    AggregationConfig,
    AggregationStage,
)
from rfid_middleware.pipeline.stages.aggregation.state import TagPresence, TagStateStore
from rfid_middleware.pipeline.stages.aggregation.zones import ZoneMap

_TEST_DB_URL = "postgresql+asyncpg://rfid:rfid_dev_password@localhost:5432/rfid_middleware"

_ZONE_CFGS = [
    {"name": "zone-a", "zone_type": "floor", "description": "Zone A - floor level"},
    {"name": "zone-b", "zone_type": "dock", "description": "Dock zone B"},
    {"name": "zone-c", "zone_type": "floor", "description": None},
]


def _db_available() -> bool:
    try:
        s = socket.create_connection(("localhost", 5432), timeout=2)
        s.close()
        return True
    except OSError:
        return False


# ---------------------------------------------------------------------------
# Shared pipeline/app fixtures (unit tests — no DB)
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


# ---------------------------------------------------------------------------
# GET /api/v1/zones — list all zones
# ---------------------------------------------------------------------------


async def test_list_zones_returns_all_configured(client, agg_stage):
    """Mock three zones and known tag counts; assert all 3 returned with counts."""
    # Populate tag state store
    now = datetime.now(timezone.utc)
    agg_stage.tag_state_store.update_or_create(
        "E28000000000000000000001", "zone-a", now, -45.0
    )
    agg_stage.tag_state_store.update_or_create(
        "E28000000000000000000002", "zone-a", now, -50.0
    )
    agg_stage.tag_state_store.update_or_create(
        "E28000000000000000000003", "zone-b", now, -55.0
    )

    resp = await client.get("/api/v1/zones")
    assert resp.status_code == 200
    zones = resp.json()

    assert len(zones) == 3
    counts = {z["zone"]: z["active_tag_count"] for z in zones}
    assert counts["zone-a"] == 2
    assert counts["zone-b"] == 1
    assert counts["zone-c"] == 0


async def test_list_zones_empty_counts(client):
    """No tags in any zone → all active_tag_count values are 0."""
    resp = await client.get("/api/v1/zones")
    assert resp.status_code == 200
    zones = resp.json()
    assert all(z["active_tag_count"] == 0 for z in zones)


async def test_list_zones_503_without_pipeline(app):
    """Missing pipeline engine returns HTTP 503."""
    del app.state.pipeline
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        resp = await c.get("/api/v1/zones")
    assert resp.status_code == 503


# ---------------------------------------------------------------------------
# GET /api/v1/zones/{zone_name}
# ---------------------------------------------------------------------------


async def test_get_zone_includes_tag_details(client, agg_stage):
    """zone-a with 5 tags; response includes tag list with correct count."""
    now = datetime.now(timezone.utc)
    epcs = [f"E280{i:020d}" for i in range(5)]
    for epc in epcs:
        agg_stage.tag_state_store.update_or_create(epc, "zone-a", now, -50.0)

    resp = await client.get("/api/v1/zones/zone-a")
    assert resp.status_code == 200
    body = resp.json()
    assert body["zone"] == "zone-a"
    assert body["active_tag_count"] == 5
    assert body["tags"] is not None
    assert len(body["tags"]) == 5
    returned_epcs = {t["epc"] for t in body["tags"]}
    assert returned_epcs == set(epcs)


async def test_get_zone_returns_zone_type_and_description(client):
    """Response includes configured zone_type and description."""
    resp = await client.get("/api/v1/zones/zone-a")
    assert resp.status_code == 200
    body = resp.json()
    assert body["zone_type"] == "floor"
    assert body["description"] == "Zone A - floor level"


async def test_get_zone_null_description(client):
    """zone-c has None description — response includes null description."""
    resp = await client.get("/api/v1/zones/zone-c")
    assert resp.status_code == 200
    body = resp.json()
    assert body["description"] is None


async def test_get_zone_not_found(client):
    """Nonexistent zone name returns HTTP 404."""
    resp = await client.get("/api/v1/zones/does-not-exist")
    assert resp.status_code == 404


# ---------------------------------------------------------------------------
# Integration tests — event history and analytics (require DB)
# ---------------------------------------------------------------------------


@pytest.mark.integration
class TestZoneEventsIntegration:
    """Integration tests for /zones/{name}/events and /zones/{name}/analytics.

    Skipped when TimescaleDB is not reachable.
    """

    @pytest.fixture(scope="class")
    def db_engine(self):
        if not _db_available():
            pytest.skip("TimescaleDB not reachable at localhost:5432")
        return create_async_engine(_TEST_DB_URL)

    @pytest.fixture(scope="class")
    def session_factory(self, db_engine):
        return async_sessionmaker(db_engine, expire_on_commit=False)

    @pytest.fixture(autouse=True)
    async def cleanup_events(self, session_factory):
        yield
        async with session_factory() as session:
            await session.execute(text("TRUNCATE TABLE zone_events"))
            await session.commit()

    @pytest.fixture
    def int_app(self, session_factory):
        """App with real zone event repo + pipeline with zone-a configured."""
        from rfid_middleware.database.repositories.zone_events import ZoneEventRepository

        _app = create_app()
        # Set up pipeline with aggregation stage
        stage = AggregationStage(config=AggregationConfig(zones=_ZONE_CFGS))
        stage.name = "aggregation"
        _app.state.pipeline = PipelineEngine(stages=[stage])

        # Override zone event repo
        repo = ZoneEventRepository(session_factory)
        _app.dependency_overrides[get_zone_event_repo] = lambda: repo
        return _app

    @pytest.fixture
    async def int_client(self, int_app):
        transport = ASGITransport(app=int_app)
        async with AsyncClient(transport=transport, base_url="http://test") as ac:
            yield ac

    @pytest.fixture
    def zone_repo(self, session_factory):
        from rfid_middleware.database.repositories.zone_events import ZoneEventRepository

        return ZoneEventRepository(session_factory)

    async def test_list_zone_events(self, int_client, zone_repo):
        """Insert zone events; query returns correct events with pagination."""
        now = datetime.now(timezone.utc)
        events = [
            {
                "event_type": "zone_entry",
                "epc": f"E280{i:020d}",
                "zone": "zone-a",
                "from_zone": None,
                "to_zone": "zone-a",
                "dwell_seconds": None,
                "read_count": 1,
                "rssi": -50.0,
                "reader_name": "reader-1",
                "antenna_port": 1,
                "enrichment_data": None,
                "timestamp": now - timedelta(minutes=10 - i),
            }
            for i in range(5)
        ]
        await zone_repo.bulk_insert_raw(events)

        resp = await int_client.get("/api/v1/zones/zone-a/events")
        assert resp.status_code == 200
        body = resp.json()
        assert body["total"] == 5
        assert len(body["items"]) == 5
        assert all(item["zone"] == "zone-a" for item in body["items"])

    async def test_list_zone_events_filter_by_type(self, int_client, zone_repo):
        """Filter by event_type returns only those events."""
        now = datetime.now(timezone.utc)
        events = [
            {
                "event_type": "zone_entry",
                "epc": "E28000000000000000000001",
                "zone": "zone-a",
                "from_zone": None,
                "to_zone": "zone-a",
                "dwell_seconds": None,
                "read_count": 1,
                "rssi": -50.0,
                "reader_name": "r1",
                "antenna_port": 1,
                "enrichment_data": None,
                "timestamp": now - timedelta(minutes=5),
            },
            {
                "event_type": "zone_exit",
                "epc": "E28000000000000000000001",
                "zone": "zone-a",
                "from_zone": "zone-a",
                "to_zone": None,
                "dwell_seconds": 120.0,
                "read_count": 10,
                "rssi": -50.0,
                "reader_name": "r1",
                "antenna_port": 1,
                "enrichment_data": None,
                "timestamp": now - timedelta(minutes=1),
            },
        ]
        await zone_repo.bulk_insert_raw(events)

        resp = await int_client.get(
            "/api/v1/zones/zone-a/events", params={"event_type": "zone_entry"}
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["total"] == 1
        assert body["items"][0]["event_type"] == "zone_entry"

    async def test_list_zone_events_pagination(self, int_client, zone_repo):
        """Pagination params applied to zone events."""
        now = datetime.now(timezone.utc)
        events = [
            {
                "event_type": "zone_entry",
                "epc": f"E280{i:020d}",
                "zone": "zone-a",
                "from_zone": None,
                "to_zone": "zone-a",
                "dwell_seconds": None,
                "read_count": 1,
                "rssi": -50.0,
                "reader_name": "r1",
                "antenna_port": 1,
                "enrichment_data": None,
                "timestamp": now - timedelta(minutes=100 - i),
            }
            for i in range(20)
        ]
        await zone_repo.bulk_insert_raw(events)

        resp = await int_client.get(
            "/api/v1/zones/zone-a/events", params={"skip": 5, "limit": 5}
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["total"] == 20
        assert len(body["items"]) == 5
        assert body["has_more"] is True

    async def test_list_zone_events_not_found(self, int_client):
        """Unknown zone returns 404 even when zone_events has data."""
        resp = await int_client.get("/api/v1/zones/does-not-exist/events")
        assert resp.status_code == 404

    async def test_get_zone_analytics(self, int_client, zone_repo):
        """Insert zone exit events with various dwell times; analytics are correct."""
        now = datetime.now(timezone.utc)
        dwell_times = [30.0, 60.0, 120.0, 180.0, 300.0]
        events = []
        for i, dwell in enumerate(dwell_times):
            events.append(
                {
                    "event_type": "zone_exit",
                    "epc": f"E280{i:020d}",
                    "zone": "zone-a",
                    "from_zone": "zone-a",
                    "to_zone": None,
                    "dwell_seconds": dwell,
                    "read_count": 5,
                    "rssi": -50.0,
                    "reader_name": "r1",
                    "antenna_port": 1,
                    "enrichment_data": None,
                    "timestamp": now - timedelta(minutes=60 - i),
                }
            )
        await zone_repo.bulk_insert_raw(events)

        since = (now - timedelta(hours=2)).isoformat()
        until = now.isoformat()
        resp = await int_client.get(
            "/api/v1/zones/zone-a/analytics",
            params={"since": since, "until": until},
        )
        assert resp.status_code == 200
        body = resp.json()

        # Basic structure checks
        assert body["zone"] == "zone-a"
        assert body["total_exits"] == 5
        # Average dwell: (30+60+120+180+300) / 5 = 138 seconds
        avg = body["avg_dwell_seconds"]
        assert avg is not None
        assert abs(avg - 138.0) < 1.0

        # Percentiles should be present (may be None if DB returns NULL for small N)
        assert "p50_dwell_seconds" in body
        assert "p90_dwell_seconds" in body
        assert "p99_dwell_seconds" in body
