"""Example plugin: Writes custom aggregated data to a database table.

Example of using the database session factory from the plugin context
to write to custom tables. Accumulates per-EPC read counts and last-seen
timestamps in memory, then flushes to a custom summary table periodically.
Creates its own table on first run if it doesn't exist.

Configuration:
    table_name: str (default: "custom_tag_summary")
    write_interval_seconds: float (default: 10.0)

YAML example::

    pipeline:
      stages:
        - name: tag-summary-writer
          type: plugin
          file: examples/database_writer.py
          class_name: DatabaseWriterPlugin
          enabled: true
          config:
            table_name: custom_tag_summary
            write_interval_seconds: 10.0
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any

import sqlalchemy as sa
from sqlalchemy import Column, DateTime, Float, Integer, MetaData, String, Table, text

from rfid_middleware.pipeline import PluginContext, PluginStage, TagReadEvent


class DatabaseWriterPlugin(PluginStage):
    """Aggregate per-EPC statistics and write them to a custom DB table.

    Demonstrates:
    - Database access via ``context.session_factory``.
    - Dynamic table creation (idempotent with ``IF NOT EXISTS``).
    - Buffered writes using a background flush task.
    - Proper ``start()``/``stop()`` lifecycle for background work.
    - Enrichment cache access for product context.
    """

    stage_type = "custom_db_writer"

    def __init__(self, config: dict[str, Any], context: PluginContext) -> None:
        super().__init__(config, context)

        self._table_name: str = config.get("table_name", "custom_tag_summary")
        self._write_interval: float = config.get("write_interval_seconds", 10.0)

        # In-memory accumulator: epc -> {count, last_rssi, last_zone, last_seen}
        self._accumulator: dict[str, dict[str, Any]] = {}
        self._flush_task: asyncio.Task[None] | None = None
        self._total_flushed: int = 0
        self._table_created: bool = False

    async def start(self) -> None:
        self._logger = self._context.logger.bind(plugin=self.name)

        # Ensure the custom table exists.
        await self._ensure_table()

        # Start background flush loop.
        self._flush_task = asyncio.create_task(
            self._flush_loop(), name=f"{self.name}_flush"
        )
        self._logger.info(
            "database_writer_plugin_started",
            table_name=self._table_name,
            write_interval_seconds=self._write_interval,
        )

    async def stop(self) -> None:
        if self._flush_task is not None:
            self._flush_task.cancel()
            try:
                await self._flush_task
            except asyncio.CancelledError:
                pass

        # Final flush of any remaining data.
        if self._accumulator:
            await self._flush()

        self._logger.info(
            "database_writer_plugin_stopped",
            total_flushed=self._total_flushed,
        )

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        now = datetime.now(timezone.utc)

        for event in events:
            entry = self._accumulator.get(event.epc)
            if entry is None:
                entry = {
                    "read_count": 0,
                    "last_rssi": event.rssi,
                    "last_zone": event.zone,
                    "last_seen": now,
                    "product_name": None,
                }
                self._accumulator[event.epc] = entry

            entry["read_count"] += 1
            entry["last_rssi"] = event.rssi
            entry["last_zone"] = event.zone
            entry["last_seen"] = now

            # Pull product name from enrichment if available.
            enrichment = self._context.get_enrichment(event.epc)
            if enrichment and enrichment.product_name:
                entry["product_name"] = enrichment.product_name

        # Pass all events through -- writing is a side effect.
        return events

    # ------------------------------------------------------------------
    # Table management
    # ------------------------------------------------------------------

    async def _ensure_table(self) -> None:
        """Create the summary table if it doesn't already exist."""
        create_sql = text(f"""
            CREATE TABLE IF NOT EXISTS {self._table_name} (
                epc          VARCHAR(64) PRIMARY KEY,
                read_count   INTEGER NOT NULL DEFAULT 0,
                last_rssi    DOUBLE PRECISION,
                last_zone    VARCHAR(128),
                product_name VARCHAR(256),
                last_seen    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        async with self._context.session_factory() as session:
            await session.execute(create_sql)
            await session.commit()
        self._table_created = True
        self._logger.debug("custom_table_ensured", table=self._table_name)

    # ------------------------------------------------------------------
    # Flush logic
    # ------------------------------------------------------------------

    async def _flush_loop(self) -> None:
        """Periodically write accumulated data to the database."""
        try:
            while True:
                await asyncio.sleep(self._write_interval)
                if self._accumulator:
                    await self._flush()
        except asyncio.CancelledError:
            return

    async def _flush(self) -> None:
        """Write all accumulated data using an upsert (INSERT ON CONFLICT)."""
        snapshot = dict(self._accumulator)
        self._accumulator.clear()

        upsert_sql = text(f"""
            INSERT INTO {self._table_name}
                (epc, read_count, last_rssi, last_zone, product_name, last_seen, updated_at)
            VALUES
                (:epc, :read_count, :last_rssi, :last_zone, :product_name, :last_seen, NOW())
            ON CONFLICT (epc) DO UPDATE SET
                read_count   = {self._table_name}.read_count + EXCLUDED.read_count,
                last_rssi    = EXCLUDED.last_rssi,
                last_zone    = EXCLUDED.last_zone,
                product_name = COALESCE(EXCLUDED.product_name, {self._table_name}.product_name),
                last_seen    = EXCLUDED.last_seen,
                updated_at   = NOW()
        """)

        try:
            async with self._context.session_factory() as session:
                for epc, data in snapshot.items():
                    await session.execute(
                        upsert_sql,
                        {
                            "epc": epc,
                            "read_count": data["read_count"],
                            "last_rssi": data["last_rssi"],
                            "last_zone": data["last_zone"],
                            "product_name": data["product_name"],
                            "last_seen": data["last_seen"],
                        },
                    )
                await session.commit()
            self._total_flushed += len(snapshot)
        except Exception as exc:
            # Put the data back so it's retried on the next flush.
            for epc, data in snapshot.items():
                existing = self._accumulator.get(epc)
                if existing:
                    existing["read_count"] += data["read_count"]
                else:
                    self._accumulator[epc] = data
            self._logger.warning(
                "custom_db_flush_failed",
                table=self._table_name,
                record_count=len(snapshot),
                error=str(exc),
            )

    def get_stats(self) -> dict[str, Any]:
        return {
            "total_flushed": self._total_flushed,
            "buffered_epcs": len(self._accumulator),
            "table_name": self._table_name,
            "table_created": self._table_created,
        }
