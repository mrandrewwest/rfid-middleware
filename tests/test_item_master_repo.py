"""Integration tests for ItemMasterRepository.

Requires a running TimescaleDB / PostgreSQL instance at localhost:5432.
Start the Docker stack first::

    .\\scripts\\start.ps1

Run with::

    pytest -m integration tests/test_item_master_repo.py
"""

from __future__ import annotations

import asyncio
import socket

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from rfid_middleware.database.exceptions import DuplicateEpcError
from rfid_middleware.database.repositories.item_master import ItemMasterRepository
from rfid_middleware.database.schemas import ItemMasterCreate, ItemMasterUpdate

pytestmark = pytest.mark.integration

# ---------------------------------------------------------------------------
# Infrastructure availability check
# ---------------------------------------------------------------------------

_DB_HOST = "localhost"
_DB_PORT = 5432

# Default URL matches the docker-compose stack credentials with localhost host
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
# Session factory fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
async def db_engine():
    """Async engine for the test database (module-scoped for speed)."""
    engine = create_async_engine(_TEST_DB_URL, echo=False)
    yield engine
    await engine.dispose()


@pytest.fixture(scope="module")
def db_session_factory(db_engine) -> async_sessionmaker[AsyncSession]:
    """Session factory bound to the test engine."""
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
    """ItemMasterRepository backed by the test database."""
    return ItemMasterRepository(db_session_factory)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _create_schema(
    epc: str,
    sku: str | None = None,
    product_name: str | None = None,
    category: str | None = None,
    description: str | None = None,
    location: str | None = None,
    owner: str | None = None,
    metadata: dict | None = None,
) -> ItemMasterCreate:
    return ItemMasterCreate(
        epc=epc,
        sku=sku,
        product_name=product_name,
        category=category,
        description=description,
        location=location,
        owner=owner,
        metadata=metadata or {},
    )


# Stable test EPCs (24-char hex)
_EPC_A = "E280117000000001A1B2C3D4"
_EPC_B = "E280117000000002A1B2C3D4"
_EPC_C = "E280117000000003A1B2C3D4"
_EPC_D = "E280117000000004A1B2C3D4"
_EPC_E = "E280117000000005A1B2C3D4"
_EPC_F = "E280117000000006A1B2C3D4"


# ---------------------------------------------------------------------------
# Create
# ---------------------------------------------------------------------------


class TestCreate:
    async def test_create_with_all_fields(self, repo: ItemMasterRepository) -> None:
        item = await repo.create(
            _create_schema(
                _EPC_A,
                sku="SKU-FULL",
                product_name="Full Widget",
                category="electronics",
                description="A widget with every field",
                location="Shelf 42",
                owner="Warehouse Mgr",
                metadata={"color": "blue", "weight_g": 150},
            )
        )
        assert item.epc == _EPC_A
        assert item.sku == "SKU-FULL"
        assert item.product_name == "Full Widget"
        assert item.category == "electronics"
        assert item.description == "A widget with every field"
        assert item.location == "Shelf 42"
        assert item.owner == "Warehouse Mgr"
        assert item.metadata_ == {"color": "blue", "weight_g": 150}
        assert item.is_active is True
        assert item.id is not None
        assert item.created_at is not None
        assert item.updated_at is not None

    async def test_create_with_minimal_fields_only_epc(
        self, repo: ItemMasterRepository
    ) -> None:
        item = await repo.create(_create_schema(_EPC_A))
        assert item.epc == _EPC_A
        assert item.sku is None
        assert item.product_name is None
        assert item.category is None
        assert item.is_active is True
        # metadata defaults to {} (server_default '{}' or None; either is acceptable)
        assert item.metadata_ in ({}, None)

    async def test_create_epc_normalized_to_uppercase(
        self, repo: ItemMasterRepository
    ) -> None:
        lower_epc = _EPC_A.lower()
        item = await repo.create(_create_schema(lower_epc))
        assert item.epc == _EPC_A  # validator uppercases it

    async def test_create_returns_item_with_db_generated_id(
        self, repo: ItemMasterRepository
    ) -> None:
        import uuid
        item = await repo.create(_create_schema(_EPC_A))
        assert isinstance(item.id, uuid.UUID)

    async def test_create_duplicate_epc_raises_duplicate_epc_error(
        self, repo: ItemMasterRepository
    ) -> None:
        await repo.create(_create_schema(_EPC_A, sku="FIRST"))
        with pytest.raises(DuplicateEpcError) as exc_info:
            await repo.create(_create_schema(_EPC_A, sku="SECOND"))
        assert exc_info.value.epc == _EPC_A


# ---------------------------------------------------------------------------
# Get by EPC
# ---------------------------------------------------------------------------


class TestGetByEpc:
    async def test_returns_correct_item_for_known_epc(
        self, repo: ItemMasterRepository
    ) -> None:
        await repo.create(_create_schema(_EPC_A, sku="SKU-A", product_name="Item A"))
        item = await repo.get_by_epc(_EPC_A)
        assert item is not None
        assert item.epc == _EPC_A
        assert item.sku == "SKU-A"

    async def test_returns_none_for_nonexistent_epc(
        self, repo: ItemMasterRepository
    ) -> None:
        result = await repo.get_by_epc("DEADBEEFDEADBEEFDEADBEEF")
        assert result is None

    async def test_retrieves_all_three_inserted_items(
        self, repo: ItemMasterRepository
    ) -> None:
        for epc, sku in ((_EPC_A, "SKU-A"), (_EPC_B, "SKU-B"), (_EPC_C, "SKU-C")):
            await repo.create(_create_schema(epc, sku=sku))

        item_a = await repo.get_by_epc(_EPC_A)
        item_b = await repo.get_by_epc(_EPC_B)
        item_c = await repo.get_by_epc(_EPC_C)

        assert item_a is not None and item_a.sku == "SKU-A"
        assert item_b is not None and item_b.sku == "SKU-B"
        assert item_c is not None and item_c.sku == "SKU-C"

    async def test_get_by_epc_returns_soft_deleted_item(
        self, repo: ItemMasterRepository
    ) -> None:
        """get_by_epc has no is_active filter — soft-deleted rows are still returned."""
        await repo.create(_create_schema(_EPC_A))
        await repo.delete(_EPC_A)

        item = await repo.get_by_epc(_EPC_A)
        assert item is not None
        assert item.is_active is False


# ---------------------------------------------------------------------------
# Get all active / get all as dict
# ---------------------------------------------------------------------------


class TestGetAllActive:
    async def test_returns_only_active_items(self, repo: ItemMasterRepository) -> None:
        for epc in (_EPC_A, _EPC_B, _EPC_C, _EPC_D, _EPC_E):
            await repo.create(_create_schema(epc))
        await repo.delete(_EPC_D)
        await repo.delete(_EPC_E)

        active = await repo.get_all_active()
        epcs = {item.epc for item in active}
        assert len(active) == 3
        assert epcs == {_EPC_A, _EPC_B, _EPC_C}

    async def test_returns_empty_list_when_no_active_items(
        self, repo: ItemMasterRepository
    ) -> None:
        active = await repo.get_all_active()
        assert active == []

    async def test_all_returned_items_are_active(
        self, repo: ItemMasterRepository
    ) -> None:
        for epc in (_EPC_A, _EPC_B):
            await repo.create(_create_schema(epc))
        active = await repo.get_all_active()
        for item in active:
            assert item.is_active is True


class TestGetAllAsDict:
    async def test_returns_dict_keyed_by_epc(
        self, repo: ItemMasterRepository
    ) -> None:
        for epc in (_EPC_A, _EPC_B, _EPC_C):
            await repo.create(_create_schema(epc, sku=f"SKU-{epc[-1]}"))

        result = await repo.get_all_as_dict()
        assert len(result) == 3
        assert set(result.keys()) == {_EPC_A, _EPC_B, _EPC_C}

    async def test_dict_values_have_correct_sku(
        self, repo: ItemMasterRepository
    ) -> None:
        await repo.create(_create_schema(_EPC_A, sku="MY-SKU"))
        result = await repo.get_all_as_dict()
        assert result[_EPC_A].sku == "MY-SKU"

    async def test_excludes_soft_deleted_items(
        self, repo: ItemMasterRepository
    ) -> None:
        for epc in (_EPC_A, _EPC_B):
            await repo.create(_create_schema(epc))
        await repo.delete(_EPC_B)

        result = await repo.get_all_as_dict()
        assert _EPC_A in result
        assert _EPC_B not in result


# ---------------------------------------------------------------------------
# Update
# ---------------------------------------------------------------------------


class TestUpdate:
    async def test_update_sku_and_product_name(
        self, repo: ItemMasterRepository
    ) -> None:
        await repo.create(_create_schema(_EPC_A, sku="OLD-SKU", product_name="Old Name"))
        updated = await repo.update(
            _EPC_A, ItemMasterUpdate(sku="NEW-SKU", product_name="New Name")
        )
        assert updated is not None
        assert updated.sku == "NEW-SKU"
        assert updated.product_name == "New Name"

    async def test_partial_update_does_not_change_other_fields(
        self, repo: ItemMasterRepository
    ) -> None:
        await repo.create(
            _create_schema(_EPC_A, sku="MY-SKU", product_name="My Product", category="gadgets")
        )
        updated = await repo.update(_EPC_A, ItemMasterUpdate(category="electronics"))
        assert updated is not None
        assert updated.category == "electronics"
        assert updated.sku == "MY-SKU"             # unchanged
        assert updated.product_name == "My Product"  # unchanged

    async def test_update_persists_to_database(
        self, repo: ItemMasterRepository
    ) -> None:
        await repo.create(_create_schema(_EPC_A, sku="ORIGINAL"))
        await repo.update(_EPC_A, ItemMasterUpdate(sku="CHANGED"))

        fetched = await repo.get_by_epc(_EPC_A)
        assert fetched is not None
        assert fetched.sku == "CHANGED"

    async def test_update_nonexistent_epc_returns_none(
        self, repo: ItemMasterRepository
    ) -> None:
        result = await repo.update(
            "DEADBEEFDEADBEEFDEADBEEF", ItemMasterUpdate(sku="X")
        )
        assert result is None

    async def test_update_sets_updated_at(
        self, repo: ItemMasterRepository
    ) -> None:
        created = await repo.create(_create_schema(_EPC_A))
        original_created_at = created.created_at
        # Small pause so timestamps differ at the database level
        await asyncio.sleep(0.05)
        updated = await repo.update(_EPC_A, ItemMasterUpdate(sku="NEW"))
        assert updated is not None
        assert updated.updated_at is not None
        assert updated.updated_at >= original_created_at

    async def test_update_metadata(self, repo: ItemMasterRepository) -> None:
        await repo.create(_create_schema(_EPC_A, metadata={"version": 1}))
        updated = await repo.update(
            _EPC_A, ItemMasterUpdate(metadata={"version": 2, "tag": "v2"})
        )
        assert updated is not None
        assert updated.metadata_ == {"version": 2, "tag": "v2"}

    async def test_update_can_clear_field_to_none(
        self, repo: ItemMasterRepository
    ) -> None:
        await repo.create(_create_schema(_EPC_A, sku="REMOVABLE"))
        updated = await repo.update(_EPC_A, ItemMasterUpdate(sku=None))
        assert updated is not None
        assert updated.sku is None


# ---------------------------------------------------------------------------
# Delete (soft)
# ---------------------------------------------------------------------------


class TestDelete:
    async def test_delete_sets_is_active_false(
        self, repo: ItemMasterRepository
    ) -> None:
        await repo.create(_create_schema(_EPC_A))
        result = await repo.delete(_EPC_A)
        assert result is True

        item = await repo.get_by_epc(_EPC_A)
        assert item is not None
        assert item.is_active is False

    async def test_deleted_item_excluded_from_get_all_active(
        self, repo: ItemMasterRepository
    ) -> None:
        await repo.create(_create_schema(_EPC_A))
        await repo.create(_create_schema(_EPC_B))
        await repo.delete(_EPC_A)

        active = await repo.get_all_active()
        epcs = {item.epc for item in active}
        assert _EPC_A not in epcs
        assert _EPC_B in epcs

    async def test_deleted_item_still_returned_by_get_by_epc(
        self, repo: ItemMasterRepository
    ) -> None:
        await repo.create(_create_schema(_EPC_A))
        await repo.delete(_EPC_A)

        item = await repo.get_by_epc(_EPC_A)
        assert item is not None  # row still in table

    async def test_delete_nonexistent_epc_returns_false(
        self, repo: ItemMasterRepository
    ) -> None:
        result = await repo.delete("DEADBEEFDEADBEEFDEADBEEF")
        assert result is False


# ---------------------------------------------------------------------------
# Bulk upsert
# ---------------------------------------------------------------------------


class TestBulkUpsert:
    async def test_bulk_upsert_inserts_new_items(
        self, repo: ItemMasterRepository
    ) -> None:
        items = [
            _create_schema(_EPC_A, sku="SKU-A"),
            _create_schema(_EPC_B, sku="SKU-B"),
            _create_schema(_EPC_C, sku="SKU-C"),
        ]
        count = await repo.bulk_upsert(items)
        assert count == 3

        for epc in (_EPC_A, _EPC_B, _EPC_C):
            item = await repo.get_by_epc(epc)
            assert item is not None

    async def test_bulk_upsert_updates_existing_items(
        self, repo: ItemMasterRepository
    ) -> None:
        await repo.create(_create_schema(_EPC_A, sku="ORIGINAL-A"))
        await repo.create(_create_schema(_EPC_B, sku="ORIGINAL-B"))

        upsert_items = [
            _create_schema(_EPC_A, sku="UPDATED-A"),
            _create_schema(_EPC_B, sku="UPDATED-B"),
            _create_schema(_EPC_C, sku="NEW-C"),
        ]
        count = await repo.bulk_upsert(upsert_items)
        assert count == 3

        item_a = await repo.get_by_epc(_EPC_A)
        item_b = await repo.get_by_epc(_EPC_B)
        item_c = await repo.get_by_epc(_EPC_C)

        assert item_a is not None and item_a.sku == "UPDATED-A"
        assert item_b is not None and item_b.sku == "UPDATED-B"
        assert item_c is not None and item_c.sku == "NEW-C"

    async def test_bulk_upsert_empty_list_returns_zero(
        self, repo: ItemMasterRepository
    ) -> None:
        count = await repo.bulk_upsert([])
        assert count == 0

    async def test_bulk_upsert_does_not_overwrite_id_or_created_at(
        self, repo: ItemMasterRepository
    ) -> None:
        created = await repo.create(_create_schema(_EPC_A, sku="ORIG"))
        original_id = created.id
        original_created_at = created.created_at

        await repo.bulk_upsert([_create_schema(_EPC_A, sku="UPSERTED")])

        item = await repo.get_by_epc(_EPC_A)
        assert item is not None
        assert item.id == original_id
        assert item.created_at == original_created_at


# ---------------------------------------------------------------------------
# Count
# ---------------------------------------------------------------------------


class TestCount:
    async def test_count_returns_active_item_count(
        self, repo: ItemMasterRepository
    ) -> None:
        for epc in (_EPC_A, _EPC_B, _EPC_C, _EPC_D, _EPC_E):
            await repo.create(_create_schema(epc))
        await repo.delete(_EPC_E)

        count = await repo.count()
        assert count == 4

    async def test_count_returns_zero_on_empty_table(
        self, repo: ItemMasterRepository
    ) -> None:
        assert await repo.count() == 0


# ---------------------------------------------------------------------------
# List filtered / count filtered
# ---------------------------------------------------------------------------


class TestListFiltered:
    async def test_returns_paginated_results(self, repo: ItemMasterRepository) -> None:
        for i, epc in enumerate((_EPC_A, _EPC_B, _EPC_C, _EPC_D, _EPC_E)):
            await repo.create(_create_schema(epc, sku=f"SKU-{i}"))

        page = await repo.list_filtered(skip=0, limit=3)
        assert len(page) == 3

        page2 = await repo.list_filtered(skip=3, limit=3)
        assert len(page2) == 2

    async def test_filter_by_category(self, repo: ItemMasterRepository) -> None:
        await repo.create(_create_schema(_EPC_A, category="electronics"))
        await repo.create(_create_schema(_EPC_B, category="electronics"))
        await repo.create(_create_schema(_EPC_C, category="tools"))

        electronics = await repo.list_filtered(category="electronics")
        assert len(electronics) == 2
        for item in electronics:
            assert item.category == "electronics"

    async def test_filter_by_sku(self, repo: ItemMasterRepository) -> None:
        await repo.create(_create_schema(_EPC_A, sku="WIDGET-001"))
        await repo.create(_create_schema(_EPC_B, sku="GADGET-001"))

        result = await repo.list_filtered(sku="WIDGET-001")
        assert len(result) == 1
        assert result[0].epc == _EPC_A

    async def test_search_by_product_name(self, repo: ItemMasterRepository) -> None:
        await repo.create(_create_schema(_EPC_A, product_name="Super Widget Pro"))
        await repo.create(_create_schema(_EPC_B, product_name="Standard Gadget"))

        result = await repo.list_filtered(search="widget")
        assert len(result) == 1
        assert result[0].epc == _EPC_A

    async def test_search_is_case_insensitive(
        self, repo: ItemMasterRepository
    ) -> None:
        await repo.create(_create_schema(_EPC_A, product_name="Widget Alpha"))
        result = await repo.list_filtered(search="WIDGET")
        assert len(result) == 1

    async def test_excludes_soft_deleted_items(
        self, repo: ItemMasterRepository
    ) -> None:
        await repo.create(_create_schema(_EPC_A))
        await repo.create(_create_schema(_EPC_B))
        await repo.delete(_EPC_A)

        result = await repo.list_filtered()
        assert len(result) == 1
        assert result[0].epc == _EPC_B


class TestCountFiltered:
    async def test_count_filtered_by_category(
        self, repo: ItemMasterRepository
    ) -> None:
        await repo.create(_create_schema(_EPC_A, category="electronics"))
        await repo.create(_create_schema(_EPC_B, category="electronics"))
        await repo.create(_create_schema(_EPC_C, category="tools"))

        assert await repo.count_filtered(category="electronics") == 2
        assert await repo.count_filtered(category="tools") == 1


# ---------------------------------------------------------------------------
# Stats
# ---------------------------------------------------------------------------


class TestGetStats:
    async def test_stats_total_active(self, repo: ItemMasterRepository) -> None:
        for epc in (_EPC_A, _EPC_B, _EPC_C):
            await repo.create(_create_schema(epc, category="electronics"))
        await repo.delete(_EPC_C)

        stats = await repo.get_stats()
        assert stats["total_active"] == 2

    async def test_stats_total_inactive(self, repo: ItemMasterRepository) -> None:
        for epc in (_EPC_A, _EPC_B):
            await repo.create(_create_schema(epc))
        await repo.delete(_EPC_A)
        await repo.delete(_EPC_B)

        stats = await repo.get_stats()
        assert stats["total_inactive"] == 2

    async def test_stats_categories_sorted_alphabetically(
        self, repo: ItemMasterRepository
    ) -> None:
        await repo.create(_create_schema(_EPC_A, category="tools"))
        await repo.create(_create_schema(_EPC_B, category="electronics"))
        await repo.create(_create_schema(_EPC_C, category="gadgets"))

        stats = await repo.get_stats()
        assert stats["categories"] == ["electronics", "gadgets", "tools"]

    async def test_stats_categories_excludes_none(
        self, repo: ItemMasterRepository
    ) -> None:
        await repo.create(_create_schema(_EPC_A, category="electronics"))
        await repo.create(_create_schema(_EPC_B))  # no category

        stats = await repo.get_stats()
        assert stats["categories"] == ["electronics"]

    async def test_stats_categories_excludes_inactive_items(
        self, repo: ItemMasterRepository
    ) -> None:
        await repo.create(_create_schema(_EPC_A, category="active-cat"))
        await repo.create(_create_schema(_EPC_B, category="deleted-cat"))
        await repo.delete(_EPC_B)

        stats = await repo.get_stats()
        assert "deleted-cat" not in stats["categories"]
        assert "active-cat" in stats["categories"]

    async def test_stats_empty_table(self, repo: ItemMasterRepository) -> None:
        stats = await repo.get_stats()
        assert stats["total_active"] == 0
        assert stats["total_inactive"] == 0
        assert stats["categories"] == []
