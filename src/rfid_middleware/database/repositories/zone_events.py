"""Repository for zone event persistence and analytics queries."""

from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Any

import structlog
from sqlalchemy import func, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rfid_middleware.database.models import ZoneEventRecord


class ZoneEventRepository:
    """Async repository for the ``zone_events`` TimescaleDB hypertable.

    Provides both write paths (bulk insert from the aggregation stage) and
    read paths (zone/EPC event history and time-series analytics queries).

    Analytics methods use raw SQL via ``text()`` where SQLAlchemy's ORM does not
    support the required PostgreSQL / TimescaleDB aggregate functions
    (``percentile_cont``, ``time_bucket``).
    """

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory
        self._log = structlog.get_logger(__name__)

    # ------------------------------------------------------------------
    # Write path
    # ------------------------------------------------------------------

    async def bulk_insert_raw(self, events: list[dict[str, Any]]) -> int:
        """Insert multiple zone events from raw dicts (emitted by AggregationStage).

        Uses SQLAlchemy Core ``INSERT`` for maximum throughput.  Raises
        ``SQLAlchemyError`` on failure so the caller can log and discard.

        Returns the number of rows inserted.
        """
        if not events:
            return 0

        stmt = pg_insert(ZoneEventRecord.__table__).values(events)
        async with self._session_factory() as session:
            try:
                await session.execute(stmt)
                await session.commit()
            except SQLAlchemyError:
                await session.rollback()
                self._log.error(
                    "zone_event_bulk_insert_failed",
                    count=len(events),
                    exc_info=True,
                )
                raise

        return len(events)

    # ------------------------------------------------------------------
    # Query: by zone
    # ------------------------------------------------------------------

    async def get_events_by_zone(
        self,
        zone: str,
        event_type: str | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        skip: int = 0,
        limit: int = 50,
        include_count: bool = True,
    ) -> tuple[list[ZoneEventRecord], int]:
        """Return zone events for *zone*, newest first, with optional filtering.

        Returns ``(records, total)`` where ``total`` is -1 when
        *include_count* is ``False``.
        """
        conditions = [ZoneEventRecord.zone == zone]
        if event_type is not None:
            conditions.append(ZoneEventRecord.event_type == event_type)
        if since is not None:
            conditions.append(ZoneEventRecord.timestamp >= since)
        if until is not None:
            conditions.append(ZoneEventRecord.timestamp <= until)

        async with self._session_factory() as session:
            stmt = (
                select(ZoneEventRecord)
                .order_by(ZoneEventRecord.timestamp.desc())
                .offset(skip)
                .limit(limit)
            )
            for cond in conditions:
                stmt = stmt.where(cond)
            result = await session.execute(stmt)
            records = list(result.scalars().all())

            total = -1
            if include_count:
                count_stmt = select(func.count()).select_from(ZoneEventRecord)
                for cond in conditions:
                    count_stmt = count_stmt.where(cond)
                total = (await session.execute(count_stmt)).scalar_one()

        return records, total

    # ------------------------------------------------------------------
    # Query: by EPC
    # ------------------------------------------------------------------

    async def get_events_by_epc(
        self,
        epc: str,
        since: datetime | None = None,
        until: datetime | None = None,
        skip: int = 0,
        limit: int = 50,
        include_count: bool = True,
    ) -> tuple[list[ZoneEventRecord], int]:
        """Return all zone events for a single *epc*, newest first.

        Returns ``(records, total)`` where ``total`` is -1 when
        *include_count* is ``False``.
        """
        conditions = [ZoneEventRecord.epc == epc]
        if since is not None:
            conditions.append(ZoneEventRecord.timestamp >= since)
        if until is not None:
            conditions.append(ZoneEventRecord.timestamp <= until)

        async with self._session_factory() as session:
            stmt = (
                select(ZoneEventRecord)
                .order_by(ZoneEventRecord.timestamp.desc())
                .offset(skip)
                .limit(limit)
            )
            for cond in conditions:
                stmt = stmt.where(cond)
            result = await session.execute(stmt)
            records = list(result.scalars().all())

            total = -1
            if include_count:
                count_stmt = select(func.count()).select_from(ZoneEventRecord)
                for cond in conditions:
                    count_stmt = count_stmt.where(cond)
                total = (await session.execute(count_stmt)).scalar_one()

        return records, total

    # ------------------------------------------------------------------
    # Analytics: percentiles
    # ------------------------------------------------------------------

    async def get_dwell_percentiles(
        self,
        zone: str,
        since: datetime,
        until: datetime,
    ) -> dict[str, float]:
        """Return P50 / P90 / P99 dwell times (seconds) for exit and transition events.

        Uses PostgreSQL's ``percentile_cont() WITHIN GROUP`` ordered-set aggregate.
        Returns zeroes when no matching events are found.
        """
        sql = text(
            """
            SELECT
                percentile_cont(0.5) WITHIN GROUP (ORDER BY dwell_seconds) AS p50,
                percentile_cont(0.9) WITHIN GROUP (ORDER BY dwell_seconds) AS p90,
                percentile_cont(0.99) WITHIN GROUP (ORDER BY dwell_seconds) AS p99
            FROM zone_events
            WHERE zone = :zone
                AND event_type IN ('zone_exit', 'zone_transition')
                AND dwell_seconds IS NOT NULL
                AND timestamp >= :since
                AND timestamp <= :until
            """
        )
        async with self._session_factory() as session:
            result = await session.execute(
                sql, {"zone": zone, "since": since, "until": until}
            )
            row = result.one_or_none()

        if row is None or row.p50 is None:
            return {
                "p50_dwell_seconds": 0.0,
                "p90_dwell_seconds": 0.0,
                "p99_dwell_seconds": 0.0,
            }
        return {
            "p50_dwell_seconds": float(row.p50),
            "p90_dwell_seconds": float(row.p90),
            "p99_dwell_seconds": float(row.p99),
        }

    # ------------------------------------------------------------------
    # Analytics: hourly entry counts
    # ------------------------------------------------------------------

    async def get_entries_by_hour(
        self,
        zone: str,
        since: datetime,
        until: datetime,
    ) -> list[dict[str, int]]:
        """Return entry counts grouped by hour-of-day (UTC, 0–23).

        Useful for displaying traffic patterns across the selected time period.
        Hours with no entries are omitted from the result.
        """
        sql = text(
            """
            SELECT
                EXTRACT(HOUR FROM timestamp AT TIME ZONE 'UTC')::integer AS hour,
                COUNT(*)::integer AS count
            FROM zone_events
            WHERE zone = :zone
                AND event_type = 'zone_entry'
                AND timestamp >= :since
                AND timestamp <= :until
            GROUP BY hour
            ORDER BY hour
            """
        )
        async with self._session_factory() as session:
            result = await session.execute(
                sql, {"zone": zone, "since": since, "until": until}
            )
            return [{"hour": row.hour, "count": row.count} for row in result.all()]

    # ------------------------------------------------------------------
    # Analytics: full zone analytics
    # ------------------------------------------------------------------

    async def get_zone_analytics(
        self,
        zone: str,
        since: datetime,
        until: datetime,
    ) -> dict[str, Any]:
        """Return aggregated zone analytics for the given time window.

        Runs four sub-queries in parallel and merges the results:

        * Basic counts (entries, exits, unique tags, dwell avg/min/max)
        * Dwell-time percentiles (P50 / P90 / P99)
        * Hourly entry breakdown (list of ``{hour, count}``)
        * Occupancy stats (peak and average simultaneous tags per hour bucket)
        """
        basic, percentiles, by_hour, occupancy = await asyncio.gather(
            self._get_basic_stats(zone, since, until),
            self.get_dwell_percentiles(zone, since, until),
            self.get_entries_by_hour(zone, since, until),
            self._get_occupancy_stats(zone, since, until),
        )
        return {
            **basic,
            **percentiles,
            "entries_by_hour": by_hour,
            **occupancy,
        }

    # ------------------------------------------------------------------
    # Analytics helpers (private)
    # ------------------------------------------------------------------

    async def _get_basic_stats(
        self, zone: str, since: datetime, until: datetime
    ) -> dict[str, Any]:
        """Return entry/exit counts, unique tag count, and dwell summary stats."""
        sql = text(
            """
            SELECT
                COUNT(*) FILTER (WHERE event_type = 'zone_entry')            AS total_entries,
                COUNT(*) FILTER (WHERE event_type = 'zone_exit')             AS total_exits,
                COUNT(DISTINCT epc)                                           AS unique_tags,
                COALESCE(
                    AVG(dwell_seconds) FILTER (
                        WHERE event_type IN ('zone_exit', 'zone_transition')
                          AND dwell_seconds IS NOT NULL
                    ), 0
                )                                                             AS avg_dwell_seconds,
                COALESCE(
                    MIN(dwell_seconds) FILTER (
                        WHERE event_type IN ('zone_exit', 'zone_transition')
                          AND dwell_seconds IS NOT NULL
                    ), 0
                )                                                             AS min_dwell_seconds,
                COALESCE(
                    MAX(dwell_seconds) FILTER (
                        WHERE event_type IN ('zone_exit', 'zone_transition')
                          AND dwell_seconds IS NOT NULL
                    ), 0
                )                                                             AS max_dwell_seconds
            FROM zone_events
            WHERE zone = :zone
              AND timestamp >= :since
              AND timestamp <= :until
            """
        )
        async with self._session_factory() as session:
            result = await session.execute(
                sql, {"zone": zone, "since": since, "until": until}
            )
            row = result.one()

        return {
            "total_entries": int(row.total_entries or 0),
            "total_exits": int(row.total_exits or 0),
            "unique_tags": int(row.unique_tags or 0),
            "avg_dwell_seconds": float(row.avg_dwell_seconds or 0.0),
            "min_dwell_seconds": float(row.min_dwell_seconds or 0.0),
            "max_dwell_seconds": float(row.max_dwell_seconds or 0.0),
        }

    async def _get_occupancy_stats(
        self, zone: str, since: datetime, until: datetime
    ) -> dict[str, Any]:
        """Return peak and average zone occupancy via 1-hour TimescaleDB buckets.

        Approximates occupancy as the number of distinct EPCs with a zone_entry
        event within each 1-hour time bucket.  This is not a precise concurrent-
        occupancy measure but is fast and practical for dashboards.
        """
        sql = text(
            """
            WITH hourly AS (
                SELECT
                    time_bucket('1 hour', timestamp)   AS bucket,
                    COUNT(DISTINCT epc)::integer        AS unique_epcs
                FROM zone_events
                WHERE zone   = :zone
                  AND event_type = 'zone_entry'
                  AND timestamp >= :since
                  AND timestamp <= :until
                GROUP BY bucket
            )
            SELECT
                COALESCE(MAX(unique_epcs), 0)          AS peak_occupancy,
                COALESCE(AVG(unique_epcs), 0.0)        AS avg_occupancy
            FROM hourly
            """
        )
        async with self._session_factory() as session:
            result = await session.execute(
                sql, {"zone": zone, "since": since, "until": until}
            )
            row = result.one()

        return {
            "peak_occupancy": int(row.peak_occupancy or 0),
            "avg_occupancy": float(row.avg_occupancy or 0.0),
        }
