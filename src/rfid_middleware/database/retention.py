"""Data retention manager — periodically purges old data from TimescaleDB."""

from __future__ import annotations

import asyncio
import time
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING

import structlog
from pydantic import BaseModel

from rfid_middleware.database.repositories.tag_reads import TagReadRepository
from rfid_middleware.observability.metrics import (
    retention_last_run_timestamp,
    retention_purged_total,
    retention_runs_total,
)

if TYPE_CHECKING:
    pass


class RetentionConfig(BaseModel):
    """Configuration for the data retention manager."""

    enabled: bool = True
    raw_reads_retention_days: int = 30
    zone_events_retention_days: int = 90
    zone_summaries_retention_days: int = 365
    check_interval_hours: float = 6.0
    run_at_startup: bool = True


class RetentionManager:
    """Periodically purges old data from TimescaleDB based on configured retention windows.

    Uses TimescaleDB ``drop_chunks`` under the hood (via the repository) rather than
    row-by-row DELETE, so large retention windows are efficient even on busy tables.

    Zone event and summary repositories are accepted as optional parameters so the
    manager can be wired up incrementally as those tables are built out.
    """

    def __init__(
        self,
        config: RetentionConfig,
        tag_read_repo: TagReadRepository,
    ) -> None:
        self._config = config
        self._tag_read_repo = tag_read_repo
        self._log = structlog.get_logger(__name__)
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        """Start the retention manager.

        If ``run_at_startup`` is True, one retention cycle is run immediately
        before the background loop launches.  A failure during the startup run
        is logged but does not prevent the background loop from starting.
        """
        if not self._config.enabled:
            self._log.info("retention_manager_disabled")
            return

        if self._config.run_at_startup:
            try:
                await self._run_retention()
            except Exception:
                self._log.exception("retention_startup_run_failed")

        self._task = asyncio.create_task(
            self._retention_loop(), name="retention_loop"
        )
        self._log.info(
            "retention_manager_started",
            check_interval_hours=self._config.check_interval_hours,
            raw_reads_retention_days=self._config.raw_reads_retention_days,
            zone_events_retention_days=self._config.zone_events_retention_days,
            zone_summaries_retention_days=self._config.zone_summaries_retention_days,
        )

    async def stop(self) -> None:
        """Cancel the background retention loop and wait for it to exit."""
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        self._log.info("retention_manager_stopped")

    async def _retention_loop(self) -> None:
        """Sleep for ``check_interval_hours``, run retention, repeat.

        Errors in ``_run_retention`` are logged and swallowed so that a
        transient database problem does not permanently stop future purges.
        ``CancelledError`` is re-raised to cleanly exit the task.
        """
        sleep_seconds = self._config.check_interval_hours * 3600
        while True:
            try:
                await asyncio.sleep(sleep_seconds)
                await self._run_retention()
            except asyncio.CancelledError:
                raise
            except Exception:
                self._log.exception("retention_cycle_failed")

    async def _run_retention(self) -> None:
        """Execute one retention pass, purging data older than configured thresholds.

        Calculates per-table cutoff timestamps, calls the appropriate repository
        method, logs what was removed, and updates Prometheus metrics.  Raises on
        error so callers can choose whether to swallow or propagate.
        """
        now = datetime.now(tz=timezone.utc)
        self._log.info("retention_run_started", timestamp=now.isoformat())

        try:
            # --- Raw tag reads (tag_read_records hypertable) ---
            raw_cutoff = now - timedelta(days=self._config.raw_reads_retention_days)
            raw_purged = await self._tag_read_repo.delete_older_than(raw_cutoff)
            retention_purged_total.labels(table="tag_read_records").inc(raw_purged)
            self._log.info(
                "retention_raw_reads_purged",
                cutoff=raw_cutoff.isoformat(),
                approx_purged=raw_purged,
            )

            # Zone event and summary tables are not yet implemented; placeholders
            # are logged at debug level so the intent is clear when they land.
            self._log.debug(
                "retention_zone_tables_skipped",
                reason="repositories_not_yet_implemented",
                zone_events_retention_days=self._config.zone_events_retention_days,
                zone_summaries_retention_days=self._config.zone_summaries_retention_days,
            )

            retention_last_run_timestamp.set(time.time())
            retention_runs_total.labels(status="success").inc()
            self._log.info("retention_run_completed")

        except Exception:
            retention_runs_total.labels(status="error").inc()
            raise
