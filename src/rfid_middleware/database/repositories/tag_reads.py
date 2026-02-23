"""Repository for bulk-writing and querying processed tag read events."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import structlog
from sqlalchemy import func, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rfid_middleware.database.exceptions import WriteError
from rfid_middleware.database.models import TagReadRecord
from rfid_middleware.database.schemas import TagReadCreate


class TagReadRepository:
    """Async repository for tag_read_records time-series data.

    Optimised for high-throughput bulk inserts via SQLAlchemy Core (not ORM
    add-per-row) and for TimescaleDB-aware data retention via ``drop_chunks``.
    """

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory
        self._log = structlog.get_logger(__name__)

    # ------------------------------------------------------------------
    # Write path
    # ------------------------------------------------------------------

    async def bulk_insert(self, records: list[TagReadCreate]) -> int:
        """Insert multiple records in a single Core INSERT statement.

        Uses ``insert().values([...])`` rather than per-row ORM ``add()``
        for maximum throughput.  Raises :exc:`WriteError` on any database
        error so the caller can implement retry or dead-letter logic.

        Returns the number of rows inserted (same as ``len(records)``).
        """
        if not records:
            return 0

        rows: list[dict[str, Any]] = [r.model_dump() for r in records]
        stmt = pg_insert(TagReadRecord.__table__).values(rows)

        async with self._session_factory() as session:
            try:
                await session.execute(stmt)
                await session.commit()
            except SQLAlchemyError as exc:
                await session.rollback()
                self._log.error(
                    "tag_read_bulk_insert_failed",
                    record_count=len(records),
                    exc_info=True,
                )
                raise WriteError(
                    "bulk insert failed", original=exc, record_count=len(records)
                ) from exc

        return len(records)

    async def insert_single(self, record: TagReadCreate) -> TagReadRecord:
        """Insert a single record and return the ORM object with server fields populated.

        Useful for testing and low-volume scenarios where the caller needs the
        auto-generated ``id``, ``pipeline_timestamp``, and ``created_at`` back.
        """
        db_record = TagReadRecord(**record.model_dump())
        async with self._session_factory() as session:
            session.add(db_record)
            await session.commit()
            await session.refresh(db_record)
            return db_record

    # ------------------------------------------------------------------
    # Query path
    # ------------------------------------------------------------------

    async def query_by_epc(
        self,
        epc: str,
        since: datetime | None = None,
        until: datetime | None = None,
        limit: int = 100,
    ) -> list[TagReadRecord]:
        """Return tag reads for a specific EPC, newest first.

        Uses the composite ``(epc, read_timestamp)`` index.  Both ``since``
        and ``until`` are inclusive.
        """
        async with self._session_factory() as session:
            stmt = (
                select(TagReadRecord)
                .where(TagReadRecord.epc == epc)
                .order_by(TagReadRecord.read_timestamp.desc())
                .limit(limit)
            )
            if since is not None:
                stmt = stmt.where(TagReadRecord.read_timestamp >= since)
            if until is not None:
                stmt = stmt.where(TagReadRecord.read_timestamp <= until)
            result = await session.execute(stmt)
            return list(result.scalars().all())

    async def query_by_zone(
        self,
        zone: str,
        since: datetime | None = None,
        until: datetime | None = None,
        limit: int = 100,
    ) -> list[TagReadRecord]:
        """Return tag reads for a specific zone, newest first."""
        async with self._session_factory() as session:
            stmt = (
                select(TagReadRecord)
                .where(TagReadRecord.zone == zone)
                .order_by(TagReadRecord.read_timestamp.desc())
                .limit(limit)
            )
            if since is not None:
                stmt = stmt.where(TagReadRecord.read_timestamp >= since)
            if until is not None:
                stmt = stmt.where(TagReadRecord.read_timestamp <= until)
            result = await session.execute(stmt)
            return list(result.scalars().all())

    async def query_recent(
        self,
        limit: int = 100,
        since: datetime | None = None,
    ) -> list[TagReadRecord]:
        """Return the most recent tag reads across all EPCs.

        Defaults ``since`` to one hour ago when not provided.
        """
        if since is None:
            since = datetime.now(tz=timezone.utc) - timedelta(hours=1)

        async with self._session_factory() as session:
            stmt = (
                select(TagReadRecord)
                .where(TagReadRecord.read_timestamp >= since)
                .order_by(TagReadRecord.read_timestamp.desc())
                .limit(limit)
            )
            result = await session.execute(stmt)
            return list(result.scalars().all())

    # ------------------------------------------------------------------
    # Aggregation queries
    # ------------------------------------------------------------------

    async def count(self, since: datetime | None = None) -> int:
        """Count of tag_read_records, optionally restricted to a time window."""
        async with self._session_factory() as session:
            stmt = select(func.count()).select_from(TagReadRecord)
            if since is not None:
                stmt = stmt.where(TagReadRecord.read_timestamp >= since)
            result = await session.execute(stmt)
            return result.scalar_one()

    async def count_by_zone(self, since: datetime | None = None) -> dict[str, int]:
        """Count of records grouped by zone, excluding null zones.

        Returns a ``{zone_name: count}`` dict.
        """
        async with self._session_factory() as session:
            stmt = (
                select(TagReadRecord.zone, func.count().label("cnt"))
                .where(TagReadRecord.zone.is_not(None))
                .group_by(TagReadRecord.zone)
            )
            if since is not None:
                stmt = stmt.where(TagReadRecord.read_timestamp >= since)
            result = await session.execute(stmt)
            return {row.zone: row.cnt for row in result.all()}

    async def get_distinct_epcs(self, since: datetime | None = None) -> list[str]:
        """List of unique EPCs seen, optionally within a time window."""
        async with self._session_factory() as session:
            stmt = select(TagReadRecord.epc).distinct()
            if since is not None:
                stmt = stmt.where(TagReadRecord.read_timestamp >= since)
            result = await session.execute(stmt)
            return [row[0] for row in result.all()]

    # ------------------------------------------------------------------
    # Filtered / advanced queries
    # ------------------------------------------------------------------

    async def query_filtered(
        self,
        *,
        epc: str | None = None,
        zone: str | None = None,
        reader_name: str | None = None,
        antenna_port: int | None = None,
        min_rssi: float | None = None,
        max_rssi: float | None = None,
        sku: str | None = None,
        category: str | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        sort_by: str = "read_timestamp",
        sort_order: str = "desc",
        skip: int = 0,
        limit: int = 50,
        include_count: bool = True,
    ) -> tuple[list[TagReadRecord], int]:
        """General-purpose filtered query with pagination and optional count.

        Dynamically builds WHERE clauses only for non-``None`` parameters.
        When *include_count* is ``False`` the total count is skipped and
        -1 is returned in its place — useful for large datasets where the
        ``COUNT(*)`` query is expensive.

        Returns ``(records, total)`` where ``total`` is -1 when
        *include_count* is ``False``.
        """
        _sort_map = {
            "timestamp": TagReadRecord.read_timestamp,
            "read_timestamp": TagReadRecord.read_timestamp,
            "epc": TagReadRecord.epc,
            "rssi": TagReadRecord.rssi,
            "reader_name": TagReadRecord.reader_name,
            "antenna_port": TagReadRecord.antenna_port,
            "pipeline_timestamp": TagReadRecord.pipeline_timestamp,
        }
        sort_col = _sort_map.get(sort_by, TagReadRecord.read_timestamp)
        order_expr = sort_col.asc() if sort_order == "asc" else sort_col.desc()

        # Build filter conditions once; apply to both data and count queries.
        conditions = []
        if epc is not None:
            conditions.append(TagReadRecord.epc == epc)
        if zone is not None:
            conditions.append(TagReadRecord.zone == zone)
        if reader_name is not None:
            conditions.append(TagReadRecord.reader_name == reader_name)
        if antenna_port is not None:
            conditions.append(TagReadRecord.antenna_port == antenna_port)
        if min_rssi is not None:
            conditions.append(TagReadRecord.rssi >= min_rssi)
        if max_rssi is not None:
            conditions.append(TagReadRecord.rssi <= max_rssi)
        if sku is not None:
            conditions.append(TagReadRecord.sku == sku)
        if category is not None:
            conditions.append(TagReadRecord.category == category)
        if since is not None:
            conditions.append(TagReadRecord.read_timestamp >= since)
        if until is not None:
            conditions.append(TagReadRecord.read_timestamp <= until)

        async with self._session_factory() as session:
            stmt = select(TagReadRecord).order_by(order_expr).offset(skip).limit(limit)
            for cond in conditions:
                stmt = stmt.where(cond)
            result = await session.execute(stmt)
            records = list(result.scalars().all())

            total = -1
            if include_count:
                count_stmt = select(func.count()).select_from(TagReadRecord)
                for cond in conditions:
                    count_stmt = count_stmt.where(cond)
                total = (await session.execute(count_stmt)).scalar_one()

        return records, total

    async def query_latest_per_epc(
        self,
        *,
        zone: str | None = None,
        since: datetime | None = None,
        skip: int = 0,
        limit: int = 50,
        include_count: bool = True,
    ) -> tuple[list[TagReadRecord], int]:
        """Return the most recent read for each unique EPC.

        Uses a PostgreSQL ``DISTINCT ON (epc)`` query ordered by
        ``epc, read_timestamp DESC``, which efficiently returns one row per
        tag without a GROUP BY + subquery.  This is one of the most commonly
        used queries in RFID applications (current tag inventory snapshot).

        *since* defaults to one hour ago when not provided.  *zone* filters
        the result to a single zone.  When *include_count* is ``False`` the
        count query (``COUNT(DISTINCT epc)``) is skipped and -1 is returned.

        Returns ``(records, total)`` where ``total`` is the number of distinct
        EPCs matching the filters (not the total rows).
        """
        if since is None:
            since = datetime.now(tz=timezone.utc) - timedelta(hours=1)

        conditions = [TagReadRecord.read_timestamp >= since]
        if zone is not None:
            conditions.append(TagReadRecord.zone == zone)

        async with self._session_factory() as session:
            # DISTINCT ON (epc) requires epc to be first in ORDER BY.
            # PostgreSQL will select the row with the largest read_timestamp
            # per epc because of the DESC ordering within each epc group.
            stmt = (
                select(TagReadRecord)
                .distinct(TagReadRecord.epc)
                .order_by(TagReadRecord.epc, TagReadRecord.read_timestamp.desc())
                .offset(skip)
                .limit(limit)
            )
            for cond in conditions:
                stmt = stmt.where(cond)
            result = await session.execute(stmt)
            records = list(result.scalars().all())

            total = -1
            if include_count:
                count_stmt = select(
                    func.count(TagReadRecord.epc.distinct())
                ).select_from(TagReadRecord)
                for cond in conditions:
                    count_stmt = count_stmt.where(cond)
                total = (await session.execute(count_stmt)).scalar_one()

        return records, total

    # ------------------------------------------------------------------
    # Data retention
    # ------------------------------------------------------------------

    async def delete_older_than(self, cutoff: datetime) -> int:
        """Delete records older than *cutoff* using TimescaleDB ``drop_chunks``.

        ``drop_chunks`` is orders of magnitude faster than a row-by-row DELETE
        because it removes entire compressed chunks.  Note that chunks are only
        dropped when **all** of their data falls before *cutoff*, so the actual
        number of rows removed may differ slightly from the returned count.

        Returns an approximate count of the rows that were older than *cutoff*
        (measured before the drop so TimescaleDB chunk rounding is visible to
        the caller).
        """
        async with self._session_factory() as session:
            # Count rows that will be dropped (approximate — chunk boundaries
            # mean drop_chunks may delete slightly fewer rows)
            count_result = await session.execute(
                text(
                    "SELECT COUNT(*) FROM tag_read_records"
                    " WHERE read_timestamp < :cutoff"
                ),
                {"cutoff": cutoff},
            )
            approx_count: int = count_result.scalar_one()

            await session.execute(
                text(
                    "SELECT drop_chunks('tag_read_records',"
                    " older_than => :cutoff::timestamptz)"
                ),
                {"cutoff": cutoff},
            )
            await session.commit()

        self._log.info(
            "tag_read_chunks_dropped",
            cutoff=cutoff.isoformat(),
            approx_deleted=approx_count,
        )
        return approx_count
