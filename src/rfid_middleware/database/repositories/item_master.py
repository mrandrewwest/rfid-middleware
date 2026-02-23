"""Repository for item_master CRUD and bulk operations."""

from __future__ import annotations

from sqlalchemy import func, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rfid_middleware.database.exceptions import DuplicateEpcError
from rfid_middleware.database.models import ItemMaster
from rfid_middleware.database.schemas import ItemMasterCreate, ItemMasterUpdate


class ItemMasterRepository:
    """Async repository for item_master reference data."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def get_by_epc(self, epc: str) -> ItemMaster | None:
        """Return the item_master row for the given EPC, or None if not found."""
        async with self._session_factory() as session:
            result = await session.execute(
                select(ItemMaster).where(ItemMaster.epc == epc)
            )
            return result.scalar_one_or_none()

    async def get_all_active(self) -> list[ItemMaster]:
        """Return all rows where is_active=True."""
        async with self._session_factory() as session:
            result = await session.execute(
                select(ItemMaster).where(ItemMaster.is_active == True)  # noqa: E712
            )
            return list(result.scalars().all())

    async def get_all_as_dict(self) -> dict[str, ItemMaster]:
        """Return all active items keyed by EPC. Convenience method for cache loading."""
        items = await self.get_all_active()
        return {item.epc: item for item in items}

    async def create(self, item: ItemMasterCreate) -> ItemMaster:
        """Insert a new item_master record. Raises DuplicateEpcError if EPC exists."""
        db_item = ItemMaster(
            epc=item.epc,
            tid=item.tid,
            sku=item.sku,
            product_name=item.product_name,
            category=item.category,
            description=item.description,
            location=item.location,
            owner=item.owner,
            metadata_=item.metadata,
        )
        async with self._session_factory() as session:
            session.add(db_item)
            try:
                await session.commit()
            except IntegrityError:
                await session.rollback()
                raise DuplicateEpcError(item.epc)
            await session.refresh(db_item)
            return db_item

    async def update(self, epc: str, updates: ItemMasterUpdate) -> ItemMaster | None:
        """Apply partial updates to an item_master row. Returns None if EPC not found."""
        async with self._session_factory() as session:
            result = await session.execute(
                select(ItemMaster).where(ItemMaster.epc == epc)
            )
            db_item = result.scalar_one_or_none()
            if db_item is None:
                return None

            update_data = updates.model_dump(exclude_unset=True)
            # Remap the schema's "metadata" key to the ORM attribute "metadata_"
            if "metadata" in update_data:
                update_data["metadata_"] = update_data.pop("metadata")

            for attr, value in update_data.items():
                setattr(db_item, attr, value)

            await session.commit()
            await session.refresh(db_item)
            return db_item

    async def delete(self, epc: str) -> bool:
        """Soft-delete by setting is_active=False. Returns True if found and deactivated."""
        async with self._session_factory() as session:
            result = await session.execute(
                select(ItemMaster).where(ItemMaster.epc == epc)
            )
            db_item = result.scalar_one_or_none()
            if db_item is None:
                return False
            db_item.is_active = False
            await session.commit()
            return True

    async def bulk_upsert(self, items: list[ItemMasterCreate]) -> int:
        """Upsert multiple items using ON CONFLICT (epc) DO UPDATE.

        Returns the number of rows inserted or updated.
        """
        if not items:
            return 0

        # Build raw dicts using DB column names (metadata_ attr → "metadata" column)
        rows = []
        for item in items:
            data = item.model_dump()
            # "metadata" key matches the DB column name directly; no rename needed here
            # because we use ItemMaster.__table__ which addresses columns by DB name
            rows.append(data)

        # Columns that must not be overwritten on conflict
        _excluded_from_update = {"id", "epc", "created_at"}

        stmt = pg_insert(ItemMaster.__table__).values(rows)
        update_cols = {
            col.name: col
            for col in stmt.excluded
            if col.name not in _excluded_from_update
        }
        stmt = stmt.on_conflict_do_update(index_elements=["epc"], set_=update_cols)

        async with self._session_factory() as session:
            result = await session.execute(stmt)
            await session.commit()
            return result.rowcount

    async def count(self) -> int:
        """Return the count of active item_master rows."""
        async with self._session_factory() as session:
            result = await session.execute(
                select(func.count()).select_from(ItemMaster).where(ItemMaster.is_active == True)  # noqa: E712
            )
            return result.scalar_one()

    async def list_filtered(
        self,
        skip: int = 0,
        limit: int = 50,
        category: str | None = None,
        sku: str | None = None,
        search: str | None = None,
    ) -> list[ItemMaster]:
        """Return paginated active items with optional filtering."""
        async with self._session_factory() as session:
            stmt = select(ItemMaster).where(ItemMaster.is_active == True)  # noqa: E712
            if category is not None:
                stmt = stmt.where(ItemMaster.category == category)
            if sku is not None:
                stmt = stmt.where(ItemMaster.sku == sku)
            if search is not None:
                stmt = stmt.where(
                    or_(
                        ItemMaster.epc.ilike(f"%{search}%"),
                        ItemMaster.sku.ilike(f"%{search}%"),
                        ItemMaster.product_name.ilike(f"%{search}%"),
                    )
                )
            stmt = stmt.offset(skip).limit(limit)
            result = await session.execute(stmt)
            return list(result.scalars().all())

    async def count_filtered(
        self,
        category: str | None = None,
        sku: str | None = None,
        search: str | None = None,
    ) -> int:
        """Return the count of active items matching the given filters."""
        async with self._session_factory() as session:
            stmt = (
                select(func.count())
                .select_from(ItemMaster)
                .where(ItemMaster.is_active == True)  # noqa: E712
            )
            if category is not None:
                stmt = stmt.where(ItemMaster.category == category)
            if sku is not None:
                stmt = stmt.where(ItemMaster.sku == sku)
            if search is not None:
                stmt = stmt.where(
                    or_(
                        ItemMaster.epc.ilike(f"%{search}%"),
                        ItemMaster.sku.ilike(f"%{search}%"),
                        ItemMaster.product_name.ilike(f"%{search}%"),
                    )
                )
            result = await session.execute(stmt)
            return result.scalar_one()

    async def get_stats(self) -> dict:
        """Return summary stats: total_active, total_inactive, distinct active categories."""
        async with self._session_factory() as session:
            active_result = await session.execute(
                select(func.count())
                .select_from(ItemMaster)
                .where(ItemMaster.is_active == True)  # noqa: E712
            )
            total_active: int = active_result.scalar_one()

            inactive_result = await session.execute(
                select(func.count())
                .select_from(ItemMaster)
                .where(ItemMaster.is_active == False)  # noqa: E712
            )
            total_inactive: int = inactive_result.scalar_one()

            cats_result = await session.execute(
                select(ItemMaster.category)
                .where(ItemMaster.is_active == True)  # noqa: E712
                .where(ItemMaster.category.is_not(None))
                .distinct()
                .order_by(ItemMaster.category)
            )
            categories: list[str] = [row[0] for row in cats_result.all()]

        return {
            "total_active": total_active,
            "total_inactive": total_inactive,
            "categories": categories,
        }
