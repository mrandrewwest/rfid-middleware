"""Integration tests for the item master REST API endpoints.

Requires a running TimescaleDB / PostgreSQL instance at localhost:5432.
Start the Docker stack first::

    .\\scripts\\start.ps1

Run with::

    pytest -m integration tests/test_item_master_api.py
"""

from __future__ import annotations

import io
import socket

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from rfid_middleware.api.app import create_app
from rfid_middleware.api.dependencies import get_item_master_repo
from rfid_middleware.database.repositories.item_master import ItemMasterRepository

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
# Session and client fixtures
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
async def api_client(db_session_factory: async_sessionmaker[AsyncSession]):
    """AsyncClient with the item master dependency wired to the test database."""
    app = create_app()

    def override_repo() -> ItemMasterRepository:
        return ItemMasterRepository(db_session_factory)

    app.dependency_overrides[get_item_master_repo] = override_repo

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_EPC_1 = "E280117000000001A1B2C3D4"
_EPC_2 = "E280117000000002A1B2C3D4"
_EPC_3 = "E280117000000003A1B2C3D4"
_EPC_4 = "E280117000000004A1B2C3D4"
_EPC_5 = "E280117000000005A1B2C3D4"


def _item_payload(
    epc: str,
    *,
    sku: str | None = None,
    product_name: str | None = None,
    category: str | None = None,
    description: str | None = None,
    location: str | None = None,
    owner: str | None = None,
    metadata: dict | None = None,
) -> dict:
    payload: dict = {"epc": epc}
    if sku is not None:
        payload["sku"] = sku
    if product_name is not None:
        payload["product_name"] = product_name
    if category is not None:
        payload["category"] = category
    if description is not None:
        payload["description"] = description
    if location is not None:
        payload["location"] = location
    if owner is not None:
        payload["owner"] = owner
    if metadata is not None:
        payload["metadata"] = metadata
    return payload


# ---------------------------------------------------------------------------
# POST /api/v1/items — create
# ---------------------------------------------------------------------------


class TestCreateItem:
    async def test_create_returns_201(self, api_client: AsyncClient) -> None:
        resp = await api_client.post("/api/v1/items", json=_item_payload(_EPC_1))
        assert resp.status_code == 201

    async def test_create_response_has_all_fields(
        self, api_client: AsyncClient
    ) -> None:
        resp = await api_client.post(
            "/api/v1/items",
            json=_item_payload(
                _EPC_1,
                sku="SKU-001",
                product_name="Test Widget",
                category="electronics",
                metadata={"color": "red"},
            ),
        )
        assert resp.status_code == 201
        body = resp.json()
        assert body["epc"] == _EPC_1
        assert body["sku"] == "SKU-001"
        assert body["product_name"] == "Test Widget"
        assert body["category"] == "electronics"
        assert body["metadata"] == {"color": "red"}
        assert body["is_active"] is True
        assert "id" in body
        assert "created_at" in body
        assert "updated_at" in body

    async def test_create_duplicate_epc_returns_409(
        self, api_client: AsyncClient
    ) -> None:
        await api_client.post("/api/v1/items", json=_item_payload(_EPC_1, sku="FIRST"))
        resp = await api_client.post(
            "/api/v1/items", json=_item_payload(_EPC_1, sku="SECOND")
        )
        assert resp.status_code == 409
        assert "already exists" in resp.json()["detail"].lower()

    async def test_create_invalid_epc_returns_422(
        self, api_client: AsyncClient
    ) -> None:
        resp = await api_client.post(
            "/api/v1/items", json={"epc": "INVALID-EPC-XYZ"}
        )
        assert resp.status_code == 422

    async def test_create_empty_epc_returns_422(
        self, api_client: AsyncClient
    ) -> None:
        resp = await api_client.post("/api/v1/items", json={"epc": ""})
        assert resp.status_code == 422

    async def test_create_missing_epc_returns_422(
        self, api_client: AsyncClient
    ) -> None:
        resp = await api_client.post("/api/v1/items", json={"sku": "NO-EPC"})
        assert resp.status_code == 422


# ---------------------------------------------------------------------------
# GET /api/v1/items — list
# ---------------------------------------------------------------------------


class TestListItems:
    async def _seed(self, client: AsyncClient, epcs: list[str], **kwargs) -> None:
        for epc in epcs:
            await client.post("/api/v1/items", json=_item_payload(epc, **kwargs))

    async def test_list_returns_all_items_with_defaults(
        self, api_client: AsyncClient
    ) -> None:
        all_epcs = [_EPC_1, _EPC_2, _EPC_3, _EPC_4, _EPC_5]
        await self._seed(api_client, all_epcs)

        resp = await api_client.get("/api/v1/items")
        assert resp.status_code == 200
        body = resp.json()
        assert body["total"] == 5
        assert len(body["items"]) == 5
        assert body["skip"] == 0
        assert body["limit"] == 50

    async def test_list_pagination_limit(self, api_client: AsyncClient) -> None:
        await self._seed(api_client, [_EPC_1, _EPC_2, _EPC_3, _EPC_4, _EPC_5])

        resp = await api_client.get("/api/v1/items?limit=3&skip=0")
        body = resp.json()
        assert len(body["items"]) == 3
        assert body["total"] == 5
        assert body["limit"] == 3

    async def test_list_pagination_skip(self, api_client: AsyncClient) -> None:
        await self._seed(api_client, [_EPC_1, _EPC_2, _EPC_3, _EPC_4, _EPC_5])

        resp = await api_client.get("/api/v1/items?limit=3&skip=3")
        body = resp.json()
        assert len(body["items"]) == 2  # 5 total − 3 skipped = 2

    async def test_list_filter_by_category(self, api_client: AsyncClient) -> None:
        await api_client.post(
            "/api/v1/items", json=_item_payload(_EPC_1, category="electronics")
        )
        await api_client.post(
            "/api/v1/items", json=_item_payload(_EPC_2, category="electronics")
        )
        await api_client.post(
            "/api/v1/items", json=_item_payload(_EPC_3, category="tools")
        )

        resp = await api_client.get("/api/v1/items?category=electronics")
        body = resp.json()
        assert body["total"] == 2
        for item in body["items"]:
            assert item["category"] == "electronics"

    async def test_list_search_by_product_name(self, api_client: AsyncClient) -> None:
        await api_client.post(
            "/api/v1/items",
            json=_item_payload(_EPC_1, product_name="Super Widget Pro"),
        )
        await api_client.post(
            "/api/v1/items",
            json=_item_payload(_EPC_2, product_name="Standard Gadget"),
        )

        resp = await api_client.get("/api/v1/items?search=widget")
        body = resp.json()
        assert body["total"] == 1
        assert body["items"][0]["epc"] == _EPC_1

    async def test_list_search_case_insensitive(self, api_client: AsyncClient) -> None:
        await api_client.post(
            "/api/v1/items",
            json=_item_payload(_EPC_1, product_name="Widget Alpha"),
        )
        resp = await api_client.get("/api/v1/items?search=WIDGET")
        assert resp.json()["total"] == 1

    async def test_list_empty_when_no_items(self, api_client: AsyncClient) -> None:
        resp = await api_client.get("/api/v1/items")
        body = resp.json()
        assert body["total"] == 0
        assert body["items"] == []

    async def test_list_excludes_soft_deleted_items(
        self, api_client: AsyncClient
    ) -> None:
        await api_client.post("/api/v1/items", json=_item_payload(_EPC_1))
        await api_client.post("/api/v1/items", json=_item_payload(_EPC_2))
        await api_client.delete(f"/api/v1/items/{_EPC_1}")

        resp = await api_client.get("/api/v1/items")
        body = resp.json()
        assert body["total"] == 1
        assert body["items"][0]["epc"] == _EPC_2


# ---------------------------------------------------------------------------
# GET /api/v1/items/stats
# ---------------------------------------------------------------------------


class TestGetStats:
    async def test_stats_returns_correct_totals(
        self, api_client: AsyncClient
    ) -> None:
        for epc in (_EPC_1, _EPC_2, _EPC_3):
            await api_client.post("/api/v1/items", json=_item_payload(epc))
        await api_client.delete(f"/api/v1/items/{_EPC_3}")

        resp = await api_client.get("/api/v1/items/stats")
        assert resp.status_code == 200
        body = resp.json()
        assert body["total_active"] == 2
        assert body["total_inactive"] == 1

    async def test_stats_categories_sorted(self, api_client: AsyncClient) -> None:
        await api_client.post(
            "/api/v1/items", json=_item_payload(_EPC_1, category="tools")
        )
        await api_client.post(
            "/api/v1/items", json=_item_payload(_EPC_2, category="electronics")
        )

        resp = await api_client.get("/api/v1/items/stats")
        body = resp.json()
        assert body["categories"] == ["electronics", "tools"]

    async def test_stats_empty_table(self, api_client: AsyncClient) -> None:
        resp = await api_client.get("/api/v1/items/stats")
        body = resp.json()
        assert body["total_active"] == 0
        assert body["total_inactive"] == 0
        assert body["categories"] == []


# ---------------------------------------------------------------------------
# POST /api/v1/items/bulk
# ---------------------------------------------------------------------------


class TestBulkUpsert:
    async def test_bulk_upsert_inserts_items(self, api_client: AsyncClient) -> None:
        payload = {
            "items": [
                _item_payload(_EPC_1, sku="SKU-1"),
                _item_payload(_EPC_2, sku="SKU-2"),
                _item_payload(_EPC_3, sku="SKU-3"),
                _item_payload(_EPC_4, sku="SKU-4"),
                _item_payload(_EPC_5, sku="SKU-5"),
            ]
        }
        resp = await api_client.post("/api/v1/items/bulk", json=payload)
        assert resp.status_code == 200
        body = resp.json()
        assert body["upserted"] == 5

    async def test_bulk_upsert_updates_existing_items(
        self, api_client: AsyncClient
    ) -> None:
        # First insert
        await api_client.post(
            "/api/v1/items/bulk",
            json={"items": [_item_payload(_EPC_1, sku="ORIGINAL")]},
        )
        # Upsert with updated SKU
        resp = await api_client.post(
            "/api/v1/items/bulk",
            json={"items": [_item_payload(_EPC_1, sku="UPDATED")]},
        )
        assert resp.status_code == 200

        # Verify the SKU was updated
        get_resp = await api_client.get(f"/api/v1/items/{_EPC_1}")
        assert get_resp.json()["sku"] == "UPDATED"

    async def test_bulk_upsert_empty_items_list(
        self, api_client: AsyncClient
    ) -> None:
        resp = await api_client.post("/api/v1/items/bulk", json={"items": []})
        assert resp.status_code == 200
        assert resp.json()["upserted"] == 0


# ---------------------------------------------------------------------------
# POST /api/v1/items/import-csv
# ---------------------------------------------------------------------------


class TestImportCsv:
    def _csv_bytes(self, rows: list[str]) -> bytes:
        return "\n".join(rows).encode("utf-8")

    async def test_csv_import_valid_rows(self, api_client: AsyncClient) -> None:
        csv_data = self._csv_bytes([
            "epc,sku,product_name,category",
            f"{_EPC_1},SKU-001,Widget One,electronics",
            f"{_EPC_2},SKU-002,Widget Two,electronics",
            f"{_EPC_3},SKU-003,Tool Three,tools",
        ])
        resp = await api_client.post(
            "/api/v1/items/import-csv",
            files={"file": ("items.csv", io.BytesIO(csv_data), "text/csv")},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["imported"] == 3
        assert body["errors"] == 0
        assert body["error_details"] == []

    async def test_csv_import_mixed_valid_and_invalid(
        self, api_client: AsyncClient
    ) -> None:
        csv_data = self._csv_bytes([
            "epc,sku,product_name",
            f"{_EPC_1},SKU-001,Valid Widget",
            f"{_EPC_2},SKU-002,Another Valid",
            f"{_EPC_3},SKU-003,Third Valid",
            "INVALID-EPC-XYZ,SKU-BAD,Bad Row",  # non-hex EPC
        ])
        resp = await api_client.post(
            "/api/v1/items/import-csv",
            files={"file": ("items.csv", io.BytesIO(csv_data), "text/csv")},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["imported"] == 3
        assert body["errors"] == 1
        assert len(body["error_details"]) == 1
        assert body["error_details"][0]["epc"] == "INVALID-EPC-XYZ"

    async def test_csv_import_extra_columns_go_to_metadata(
        self, api_client: AsyncClient
    ) -> None:
        csv_data = self._csv_bytes([
            "epc,sku,color,weight_kg",
            f"{_EPC_1},SKU-001,blue,0.5",
        ])
        await api_client.post(
            "/api/v1/items/import-csv",
            files={"file": ("items.csv", io.BytesIO(csv_data), "text/csv")},
        )
        get_resp = await api_client.get(f"/api/v1/items/{_EPC_1}")
        assert get_resp.status_code == 200
        body = get_resp.json()
        assert body["metadata"].get("color") == "blue"
        assert body["metadata"].get("weight_kg") == "0.5"

    async def test_csv_import_missing_epc_column_returns_422(
        self, api_client: AsyncClient
    ) -> None:
        csv_data = self._csv_bytes([
            "sku,product_name",
            "SKU-001,Widget",
        ])
        resp = await api_client.post(
            "/api/v1/items/import-csv",
            files={"file": ("items.csv", io.BytesIO(csv_data), "text/csv")},
        )
        assert resp.status_code == 422

    async def test_csv_import_empty_epc_value_counted_as_error(
        self, api_client: AsyncClient
    ) -> None:
        csv_data = self._csv_bytes([
            "epc,sku",
            f"{_EPC_1},SKU-001",
            ",SKU-BAD",  # empty EPC
        ])
        resp = await api_client.post(
            "/api/v1/items/import-csv",
            files={"file": ("items.csv", io.BytesIO(csv_data), "text/csv")},
        )
        body = resp.json()
        assert body["imported"] == 1
        assert body["errors"] == 1


# ---------------------------------------------------------------------------
# GET /api/v1/items/{epc} — get single
# ---------------------------------------------------------------------------


class TestGetItem:
    async def test_get_returns_correct_item(self, api_client: AsyncClient) -> None:
        await api_client.post(
            "/api/v1/items",
            json=_item_payload(_EPC_1, sku="SKU-GET", product_name="Get Me"),
        )
        resp = await api_client.get(f"/api/v1/items/{_EPC_1}")
        assert resp.status_code == 200
        body = resp.json()
        assert body["epc"] == _EPC_1
        assert body["sku"] == "SKU-GET"
        assert body["product_name"] == "Get Me"

    async def test_get_nonexistent_epc_returns_404(
        self, api_client: AsyncClient
    ) -> None:
        resp = await api_client.get(f"/api/v1/items/{_EPC_1}")
        assert resp.status_code == 404

    async def test_get_epc_is_case_insensitive(self, api_client: AsyncClient) -> None:
        await api_client.post("/api/v1/items", json=_item_payload(_EPC_1))
        resp = await api_client.get(f"/api/v1/items/{_EPC_1.lower()}")
        assert resp.status_code == 200
        assert resp.json()["epc"] == _EPC_1

    async def test_get_soft_deleted_item_still_returns_200(
        self, api_client: AsyncClient
    ) -> None:
        """get_by_epc has no is_active filter — soft-deleted rows are still returned."""
        await api_client.post("/api/v1/items", json=_item_payload(_EPC_1))
        await api_client.delete(f"/api/v1/items/{_EPC_1}")

        resp = await api_client.get(f"/api/v1/items/{_EPC_1}")
        assert resp.status_code == 200
        assert resp.json()["is_active"] is False


# ---------------------------------------------------------------------------
# PATCH /api/v1/items/{epc} — update
# ---------------------------------------------------------------------------


class TestUpdateItem:
    async def test_patch_updates_fields(self, api_client: AsyncClient) -> None:
        await api_client.post(
            "/api/v1/items",
            json=_item_payload(_EPC_1, sku="OLD-SKU", product_name="Old Name"),
        )
        resp = await api_client.patch(
            f"/api/v1/items/{_EPC_1}",
            json={"sku": "NEW-SKU", "product_name": "New Name"},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["sku"] == "NEW-SKU"
        assert body["product_name"] == "New Name"

    async def test_patch_is_partial_unchanged_fields_stay(
        self, api_client: AsyncClient
    ) -> None:
        await api_client.post(
            "/api/v1/items",
            json=_item_payload(_EPC_1, sku="MY-SKU", category="electronics"),
        )
        resp = await api_client.patch(
            f"/api/v1/items/{_EPC_1}", json={"category": "gadgets"}
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["category"] == "gadgets"
        assert body["sku"] == "MY-SKU"  # unchanged

    async def test_patch_nonexistent_epc_returns_404(
        self, api_client: AsyncClient
    ) -> None:
        resp = await api_client.patch(
            f"/api/v1/items/{_EPC_1}", json={"sku": "X"}
        )
        assert resp.status_code == 404

    async def test_patch_returns_updated_item_in_response(
        self, api_client: AsyncClient
    ) -> None:
        await api_client.post("/api/v1/items", json=_item_payload(_EPC_1))
        resp = await api_client.patch(
            f"/api/v1/items/{_EPC_1}", json={"location": "Shelf B"}
        )
        assert resp.status_code == 200
        assert resp.json()["location"] == "Shelf B"

    async def test_patch_epc_is_case_insensitive(
        self, api_client: AsyncClient
    ) -> None:
        await api_client.post("/api/v1/items", json=_item_payload(_EPC_1))
        resp = await api_client.patch(
            f"/api/v1/items/{_EPC_1.lower()}", json={"sku": "UPPER-WORKS"}
        )
        assert resp.status_code == 200
        assert resp.json()["sku"] == "UPPER-WORKS"


# ---------------------------------------------------------------------------
# DELETE /api/v1/items/{epc} — soft delete
# ---------------------------------------------------------------------------


class TestDeleteItem:
    async def test_delete_returns_204(self, api_client: AsyncClient) -> None:
        await api_client.post("/api/v1/items", json=_item_payload(_EPC_1))
        resp = await api_client.delete(f"/api/v1/items/{_EPC_1}")
        assert resp.status_code == 204

    async def test_delete_soft_deletes_item(self, api_client: AsyncClient) -> None:
        await api_client.post("/api/v1/items", json=_item_payload(_EPC_1))
        await api_client.delete(f"/api/v1/items/{_EPC_1}")

        # Row still exists, but is_active is False
        get_resp = await api_client.get(f"/api/v1/items/{_EPC_1}")
        assert get_resp.status_code == 200
        assert get_resp.json()["is_active"] is False

    async def test_delete_removed_from_list_endpoint(
        self, api_client: AsyncClient
    ) -> None:
        await api_client.post("/api/v1/items", json=_item_payload(_EPC_1))
        await api_client.post("/api/v1/items", json=_item_payload(_EPC_2))
        await api_client.delete(f"/api/v1/items/{_EPC_1}")

        list_resp = await api_client.get("/api/v1/items")
        epcs = [i["epc"] for i in list_resp.json()["items"]]
        assert _EPC_1 not in epcs
        assert _EPC_2 in epcs

    async def test_delete_nonexistent_epc_returns_404(
        self, api_client: AsyncClient
    ) -> None:
        resp = await api_client.delete(f"/api/v1/items/{_EPC_1}")
        assert resp.status_code == 404

    async def test_delete_epc_is_case_insensitive(
        self, api_client: AsyncClient
    ) -> None:
        await api_client.post("/api/v1/items", json=_item_payload(_EPC_1))
        resp = await api_client.delete(f"/api/v1/items/{_EPC_1.lower()}")
        assert resp.status_code == 204


# ---------------------------------------------------------------------------
# Route ordering sanity: static paths must not be matched as /{epc}
# ---------------------------------------------------------------------------


class TestRouteOrdering:
    async def test_stats_path_not_matched_as_epc(
        self, api_client: AsyncClient
    ) -> None:
        """GET /stats must hit the /stats endpoint, not /{epc} with epc='stats'."""
        resp = await api_client.get("/api/v1/items/stats")
        # Should return stats dict, not a 422/404 from EPC validation
        assert resp.status_code == 200
        body = resp.json()
        assert "total_active" in body

    async def test_bulk_path_not_matched_as_epc(
        self, api_client: AsyncClient
    ) -> None:
        """POST /bulk must hit the /bulk endpoint, not /{epc}."""
        resp = await api_client.post(
            "/api/v1/items/bulk", json={"items": []}
        )
        assert resp.status_code == 200
        assert "upserted" in resp.json()
