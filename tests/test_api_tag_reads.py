"""Integration tests for GET /api/v1/reads endpoints.

Requires TimescaleDB running at localhost:5432.
Run with: pytest -m integration
"""

from __future__ import annotations

import socket
from datetime import datetime, timedelta, timezone

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from rfid_middleware.api.app import create_app
from rfid_middleware.api.dependencies import get_tag_read_repo
from rfid_middleware.api.subscriptions import SubscriptionManager
from rfid_middleware.database.repositories.tag_reads import TagReadRepository
from rfid_middleware.database.schemas import TagReadCreate

_TEST_DB_URL = "postgresql+asyncpg://rfid:rfid_dev_password@localhost:5432/rfid_middleware"

pytestmark = pytest.mark.integration


def _db_available() -> bool:
    try:
        s = socket.create_connection(("localhost", 5432), timeout=2)
        s.close()
        return True
    except OSError:
        return False


if not _db_available():
    pytestmark = [
        pytest.mark.integration,
        pytest.mark.skip(reason="TimescaleDB not reachable at localhost:5432"),
    ]


# ---------------------------------------------------------------------------
# Module-scoped DB setup
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def db_engine():
    return create_async_engine(_TEST_DB_URL)


@pytest.fixture(scope="module")
def session_factory(db_engine):
    return async_sessionmaker(db_engine, expire_on_commit=False)


@pytest.fixture(autouse=True)
async def cleanup_reads(session_factory):
    yield
    async with session_factory() as session:
        await session.execute(text("TRUNCATE TABLE tag_read_records"))
        await session.commit()


# ---------------------------------------------------------------------------
# App / client fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def app(session_factory):
    _app = create_app()
    repo = TagReadRepository(session_factory)
    _app.dependency_overrides[get_tag_read_repo] = lambda: repo
    _app.state.subscription_manager = SubscriptionManager()
    return _app


@pytest.fixture
async def client(app):
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac


@pytest.fixture
def repo(session_factory):
    return TagReadRepository(session_factory)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_record(
    epc: str = "E28011700000021519A04BC8",
    reader_name: str = "reader-1",
    zone: str | None = None,
    rssi: float = -50.0,
    offset_seconds: int = 0,
) -> TagReadCreate:
    ts = datetime.now(timezone.utc) - timedelta(seconds=offset_seconds)
    return TagReadCreate(
        epc=epc,
        tid=None,
        reader_name=reader_name,
        antenna_port=1,
        rssi=rssi,
        phase_angle=None,
        frequency=None,
        read_timestamp=ts,
        zone=zone,
        sku=None,
        product_name=None,
        category=None,
        enrichment_data=None,
    )


# ---------------------------------------------------------------------------
# GET /api/v1/reads — no filter
# ---------------------------------------------------------------------------


async def test_list_reads_no_filter_returns_all(client, repo):
    """Insert 10 reads, query without filter, assert 10 returned with correct metadata."""
    records = [_make_record(f"E280{i:020d}", offset_seconds=i) for i in range(10)]
    await repo.bulk_insert(records)

    resp = await client.get("/api/v1/reads")
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 10
    assert len(body["items"]) == 10
    assert body["skip"] == 0
    assert body["limit"] == 50
    assert body["has_more"] is False


# ---------------------------------------------------------------------------
# GET /api/v1/reads?epc=X — filter by EPC
# ---------------------------------------------------------------------------


async def test_list_reads_filter_by_epc(client, repo):
    """Insert reads for 3 EPCs, query for one, assert only that EPC returned."""
    epcs = [
        "E28000000000000000000001",
        "E28000000000000000000002",
        "E28000000000000000000003",
    ]
    records = [_make_record(epc, offset_seconds=i) for i, epc in enumerate(epcs)]
    await repo.bulk_insert(records)

    resp = await client.get("/api/v1/reads", params={"epc": epcs[0]})
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 1
    assert all(item["epc"] == epcs[0] for item in body["items"])


# ---------------------------------------------------------------------------
# GET /api/v1/reads?zone=dock-door-1 — filter by zone
# ---------------------------------------------------------------------------


async def test_list_reads_filter_by_zone(client, repo):
    """Filter by zone returns only reads from that zone."""
    await repo.bulk_insert(
        [
            _make_record("E28000000000000000000001", zone="dock-door-1"),
            _make_record("E28000000000000000000002", zone="dock-door-2"),
            _make_record("E28000000000000000000003", zone=None),
        ]
    )

    resp = await client.get("/api/v1/reads", params={"zone": "dock-door-1"})
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 1
    assert body["items"][0]["zone"] == "dock-door-1"


# ---------------------------------------------------------------------------
# GET /api/v1/reads?min_rssi=-50 — RSSI filter
# ---------------------------------------------------------------------------


async def test_list_reads_filter_by_min_rssi(client, repo):
    """Filter by min_rssi=-50 excludes reads with RSSI < -50; boundary is inclusive."""
    await repo.bulk_insert(
        [
            _make_record("E28000000000000000000001", rssi=-30.0),  # passes
            _make_record("E28000000000000000000002", rssi=-60.0),  # filtered
            _make_record("E28000000000000000000003", rssi=-50.0),  # boundary passes
        ]
    )

    resp = await client.get("/api/v1/reads", params={"min_rssi": -50.0})
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 2
    for item in body["items"]:
        assert item["rssi"] >= -50.0


# ---------------------------------------------------------------------------
# Combined filters — EPC + zone + time range
# ---------------------------------------------------------------------------


async def test_list_reads_combined_filters(client, repo):
    """EPC + zone + time range filters are ANDed; only their intersection is returned."""
    now = datetime.now(timezone.utc)
    target_epc = "E28000000000000000000001"

    await repo.bulk_insert(
        [
            # Match: correct EPC, correct zone, in time range
            TagReadCreate(
                epc=target_epc,
                tid=None,
                reader_name="r1",
                antenna_port=1,
                rssi=-45.0,
                phase_angle=None,
                frequency=None,
                read_timestamp=now - timedelta(minutes=5),
                zone="dock-door-1",
                sku=None,
                product_name=None,
                category=None,
                enrichment_data=None,
            ),
            # Wrong zone
            TagReadCreate(
                epc=target_epc,
                tid=None,
                reader_name="r1",
                antenna_port=1,
                rssi=-45.0,
                phase_angle=None,
                frequency=None,
                read_timestamp=now - timedelta(minutes=5),
                zone="dock-door-2",
                sku=None,
                product_name=None,
                category=None,
                enrichment_data=None,
            ),
            # Out of time range
            TagReadCreate(
                epc=target_epc,
                tid=None,
                reader_name="r1",
                antenna_port=1,
                rssi=-45.0,
                phase_angle=None,
                frequency=None,
                read_timestamp=now - timedelta(hours=2),
                zone="dock-door-1",
                sku=None,
                product_name=None,
                category=None,
                enrichment_data=None,
            ),
        ]
    )

    since = (now - timedelta(hours=1)).isoformat()
    until = now.isoformat()
    resp = await client.get(
        "/api/v1/reads",
        params={
            "epc": target_epc,
            "zone": "dock-door-1",
            "since": since,
            "until": until,
        },
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 1
    assert body["items"][0]["epc"] == target_epc
    assert body["items"][0]["zone"] == "dock-door-1"


# ---------------------------------------------------------------------------
# Pagination
# ---------------------------------------------------------------------------


async def test_list_reads_pagination(client, repo):
    """Insert 100 reads. limit=10 skip=20 → 10 items, total=100, has_more=True."""
    records = [_make_record(f"E280{i:020d}", offset_seconds=i) for i in range(100)]
    await repo.bulk_insert(records)

    resp = await client.get("/api/v1/reads", params={"skip": 20, "limit": 10})
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 100
    assert len(body["items"]) == 10
    assert body["skip"] == 20
    assert body["limit"] == 10
    assert body["has_more"] is True


# ---------------------------------------------------------------------------
# Sort order
# ---------------------------------------------------------------------------


async def test_list_reads_sort_order_asc(client, repo):
    """sort_order=asc returns reads in ascending read_timestamp order."""
    epc = "E28000000000000000000001"
    records = [_make_record(epc, offset_seconds=30 - (i * 10)) for i in range(3)]
    await repo.bulk_insert(records)

    resp = await client.get(
        "/api/v1/reads",
        params={"epc": epc, "sort_order": "asc"},
    )
    assert resp.status_code == 200
    items = resp.json()["items"]
    assert len(items) == 3
    timestamps = [item["read_timestamp"] for item in items]
    assert timestamps == sorted(timestamps)


# ---------------------------------------------------------------------------
# GET /api/v1/reads/latest — most recent read per EPC
# ---------------------------------------------------------------------------


async def test_latest_per_epc_returns_one_per_epc(client, repo):
    """Insert multiple reads per EPC; latest returns one result per unique EPC."""
    now = datetime.now(timezone.utc)
    epcs = ["E28000000000000000000001", "E28000000000000000000002"]

    # 3 reads for EPC 0, 2 reads for EPC 1
    records = [
        TagReadCreate(
            epc=epcs[0],
            tid=None,
            reader_name="r1",
            antenna_port=1,
            rssi=-40.0,
            phase_angle=None,
            frequency=None,
            read_timestamp=now - timedelta(minutes=10),
            zone=None,
            sku=None,
            product_name=None,
            category=None,
            enrichment_data=None,
        ),
        TagReadCreate(
            epc=epcs[0],
            tid=None,
            reader_name="r1",
            antenna_port=1,
            rssi=-45.0,
            phase_angle=None,
            frequency=None,
            read_timestamp=now - timedelta(minutes=1),
            zone=None,
            sku=None,
            product_name=None,
            category=None,
            enrichment_data=None,
        ),
        TagReadCreate(
            epc=epcs[1],
            tid=None,
            reader_name="r1",
            antenna_port=1,
            rssi=-55.0,
            phase_angle=None,
            frequency=None,
            read_timestamp=now - timedelta(minutes=2),
            zone=None,
            sku=None,
            product_name=None,
            category=None,
            enrichment_data=None,
        ),
    ]
    await repo.bulk_insert(records)

    since = (now - timedelta(hours=1)).isoformat()
    resp = await client.get("/api/v1/reads/latest", params={"since": since})
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 2
    returned_epcs = {item["epc"] for item in body["items"]}
    assert returned_epcs == set(epcs)


# ---------------------------------------------------------------------------
# Empty results
# ---------------------------------------------------------------------------


async def test_list_reads_empty_results(client, repo):
    """Query with filters that match nothing returns empty items list."""
    await repo.bulk_insert([_make_record("E28000000000000000000001")])

    resp = await client.get(
        "/api/v1/reads", params={"epc": "NONEXISTENT000000000000000"}
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 0
    assert body["items"] == []
    assert body["has_more"] is False


# ---------------------------------------------------------------------------
# Time range validation
# ---------------------------------------------------------------------------


async def test_list_reads_time_range_invalid(client):
    """since >= until returns HTTP 400."""
    now = datetime.now(timezone.utc)
    since = now.isoformat()
    until = (now - timedelta(hours=1)).isoformat()

    resp = await client.get("/api/v1/reads", params={"since": since, "until": until})
    assert resp.status_code == 400
