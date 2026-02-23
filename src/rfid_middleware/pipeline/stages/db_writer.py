"""Database writer pipeline stage — terminal stage that persists tag reads to TimescaleDB."""

from __future__ import annotations

import asyncio
import time
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from rfid_middleware.api.subscriptions import SubscriptionManager

import structlog
from pydantic import BaseModel

from rfid_middleware.database.repositories.tag_reads import TagReadRepository
from rfid_middleware.database.schemas import TagReadCreate
from rfid_middleware.observability.metrics import (
    db_writer_backpressure_total,
    db_writer_batch_size,
    db_writer_batches_total,
    db_writer_buffer_size,
    db_writer_buffer_utilization,
    db_writer_dropped_total,
    db_writer_flush_duration_seconds,
    db_writer_received_total,
    db_writer_retries_total,
    db_writer_written_total,
)
from rfid_middleware.pipeline.base import PipelineStage, TagReadEvent


class DbWriterConfig(BaseModel):
    """Configuration for the database writer stage."""

    batch_size: int = 100
    flush_interval_seconds: float = 2.0
    max_buffer_size: int = 10000
    retry_attempts: int = 3
    retry_delay_seconds: float = 1.0
    enable_wal: bool = False
    wal_directory: str = "data/wal"


@dataclass
class DbWriterStats:
    received: int = 0
    written: int = 0
    dropped: int = 0
    batches_written: int = 0
    batches_failed: int = 0
    retries: int = 0
    backpressure_events: int = 0


class DatabaseWriterStage(PipelineStage):
    """Terminal pipeline stage that buffers and bulk-inserts tag reads into TimescaleDB.

    Design notes:
    - Uses ``asyncio.Queue`` as the buffer so back-pressure is automatic: when
      the queue is full, ``put()`` blocks the caller until the flush loop drains
      some space.
    - A background ``_flush_loop`` task drains the queue using time-based OR
      batch-size flushing, whichever threshold is reached first.
    - Failed writes are retried with exponential backoff.  After all retries are
      exhausted the batch is dropped and logged.
    - On shutdown, any events remaining in the buffer are flushed before the
      database connection pool is closed.  The caller must stop the pipeline
      *before* disposing the database engine to ensure the shutdown drain can
      complete successfully.
    - When WAL is enabled, each batch is serialised to disk before the database
      insert.  On restart, unacknowledged WAL files are replayed automatically.
    """

    def __init__(
        self,
        config: DbWriterConfig,
        repository: TagReadRepository,
        subscription_manager: SubscriptionManager | None = None,
        logger: Any | None = None,
    ) -> None:
        self._config = config
        self._repository = repository
        self._subscription_manager = subscription_manager
        self._log = logger or structlog.get_logger(__name__)
        self._buffer: asyncio.Queue[TagReadCreate] = asyncio.Queue(
            maxsize=config.max_buffer_size
        )
        self._flush_task: asyncio.Task | None = None
        self._stats = DbWriterStats()
        self._wal = None  # Initialized in start() if enable_wal is True

    # ------------------------------------------------------------------
    # PipelineStage interface
    # ------------------------------------------------------------------

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        """Accept events into the buffer and return an empty list (terminal stage).

        Blocks on ``put()`` if the buffer is full, providing back-pressure to
        the upstream pipeline.  Back-pressure is logged once per call to avoid
        log flooding while blocked.
        """
        backpressure_logged = False

        for event in events:
            # Publish to SSE subscribers before buffering so live clients see
            # events even if the write buffer is temporarily full.
            if self._subscription_manager is not None:
                self._subscription_manager.publish(event)

            record = TagReadCreate.from_tag_read_event(event)

            if self._buffer.full():
                self._stats.backpressure_events += 1
                db_writer_backpressure_total.inc()
                if not backpressure_logged:
                    backpressure_logged = True
                    self._log.warning(
                        "db_writer_backpressure",
                        buffer_size=self._buffer.qsize(),
                        max_buffer_size=self._config.max_buffer_size,
                    )

            await self._buffer.put(record)
            self._stats.received += 1
            db_writer_received_total.inc()

        db_writer_buffer_size.set(self._buffer.qsize())
        db_writer_buffer_utilization.set(
            self._buffer.qsize() / self._config.max_buffer_size
        )
        return []

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Initialize WAL (if enabled), replay any pending entries, and start the flush loop."""
        if self._config.enable_wal:
            from rfid_middleware.pipeline.stages.wal import WriteAheadLog

            wal_dir = Path(self._config.wal_directory)
            await asyncio.to_thread(wal_dir.mkdir, parents=True, exist_ok=True)
            self._wal = WriteAheadLog(wal_dir)
            replayed = await self._wal.replay(self._repository)
            if replayed > 0:
                self._log.info("db_writer_wal_replayed_on_start", count=replayed)

        self._flush_task = asyncio.create_task(
            self._flush_loop(), name="db_writer_flush"
        )
        self._log.info(
            "db_writer_stage_started",
            batch_size=self._config.batch_size,
            flush_interval_seconds=self._config.flush_interval_seconds,
            max_buffer_size=self._config.max_buffer_size,
            retry_attempts=self._config.retry_attempts,
            enable_wal=self._config.enable_wal,
        )

    async def stop(self) -> None:
        """Cancel the flush loop and drain any remaining buffered events to the database."""
        if self._flush_task is not None:
            self._flush_task.cancel()
            try:
                await self._flush_task
            except asyncio.CancelledError:
                pass

        # Graceful shutdown drain — do not lose events already accepted into the buffer.
        remaining = self._drain_buffer()
        if remaining:
            self._log.info(
                "db_writer_draining_on_shutdown", remaining_events=len(remaining)
            )
            for i in range(0, len(remaining), self._config.batch_size):
                batch = remaining[i : i + self._config.batch_size]
                await self._write_batch(batch)

        self._log.info("db_writer_stage_stopped", **asdict(self._stats))

    # ------------------------------------------------------------------
    # Flush loop
    # ------------------------------------------------------------------

    async def _flush_loop(self) -> None:
        """Background task: continuously drain the buffer and write batches to the database.

        Uses ``asyncio.wait_for`` with a timeout on the initial ``get()`` to
        implement time-based flushing: even if ``batch_size`` is never reached,
        any buffered events are written within ``flush_interval_seconds``.
        """
        try:
            while True:
                # Block until the first event arrives, or the interval elapses.
                try:
                    first = await asyncio.wait_for(
                        self._buffer.get(),
                        timeout=self._config.flush_interval_seconds,
                    )
                except asyncio.TimeoutError:
                    # Nothing arrived in this interval; loop and wait again.
                    continue

                # Greedily drain up to batch_size - 1 more without blocking.
                batch = [first]
                while len(batch) < self._config.batch_size:
                    try:
                        batch.append(self._buffer.get_nowait())
                    except asyncio.QueueEmpty:
                        break

                await self._write_batch(batch)

        except asyncio.CancelledError:
            raise

    # ------------------------------------------------------------------
    # Write with retry
    # ------------------------------------------------------------------

    async def _write_batch(self, batch: list[TagReadCreate]) -> None:
        """Write *batch* to the database, retrying on failure with exponential backoff.

        Retry schedule (with retry_delay_seconds=1.0):
          attempt 1 → sleep 1 s, attempt 2 → sleep 2 s, attempt 3 → sleep 4 s.

        If all retries are exhausted the batch is dropped: events are counted in
        ``_stats.dropped`` and the Prometheus ``dropped`` counter is incremented.
        When WAL is enabled, the WAL file is left on disk for manual recovery.
        """
        start = time.monotonic()

        # Write to WAL before attempting the database insert.
        batch_id: str | None = None
        if self._wal is not None:
            batch_id = str(uuid.uuid4())
            await self._wal.write(batch_id, [r.model_dump() for r in batch])

        success = False
        last_exc: Exception | None = None

        # Initial attempt.
        try:
            await self._repository.bulk_insert(batch)
            success = True
        except Exception as exc:
            last_exc = exc

        # Retry loop with exponential backoff.
        if not success:
            for attempt in range(self._config.retry_attempts):
                delay = self._config.retry_delay_seconds * (2**attempt)
                self._log.warning(
                    "db_writer_write_failed_retrying",
                    attempt=attempt + 1,
                    max_retries=self._config.retry_attempts,
                    delay_seconds=delay,
                    batch_size=len(batch),
                    error=str(last_exc),
                )
                self._stats.retries += 1
                db_writer_retries_total.inc()
                await asyncio.sleep(delay)

                try:
                    await self._repository.bulk_insert(batch)
                    success = True
                    break
                except Exception as exc:
                    last_exc = exc

        elapsed = time.monotonic() - start
        db_writer_flush_duration_seconds.observe(elapsed)
        db_writer_batch_size.observe(len(batch))

        if success:
            self._stats.written += len(batch)
            self._stats.batches_written += 1
            db_writer_written_total.inc(len(batch))
            db_writer_batches_total.labels(status="success").inc()
            if batch_id is not None and self._wal is not None:
                await self._wal.mark_complete(batch_id)
        else:
            self._log.error(
                "db_writer_batch_dropped",
                batch_size=len(batch),
                epcs=[r.epc for r in batch],
                error=str(last_exc),
            )
            self._stats.dropped += len(batch)
            self._stats.batches_failed += 1
            db_writer_dropped_total.inc(len(batch))
            db_writer_batches_total.labels(status="failed").inc()
            # When WAL is enabled the file is deliberately kept for manual recovery.

        db_writer_buffer_size.set(self._buffer.qsize())
        db_writer_buffer_utilization.set(
            self._buffer.qsize() / self._config.max_buffer_size
        )

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _drain_buffer(self, max_items: int | None = None) -> list[TagReadCreate]:
        """Pull all currently available items from the queue without blocking.

        Returns up to *max_items* records (or all available if ``None``).
        """
        items: list[TagReadCreate] = []
        while True:
            if max_items is not None and len(items) >= max_items:
                break
            try:
                items.append(self._buffer.get_nowait())
            except asyncio.QueueEmpty:
                break
        return items

    def get_stats(self) -> dict[str, int]:
        """Return a snapshot of the current writer statistics."""
        return asdict(self._stats)

    def get_buffer_usage(self) -> dict[str, Any]:
        """Return current buffer size, capacity, and utilization fraction."""
        size = self._buffer.qsize()
        max_size = self._config.max_buffer_size
        return {
            "size": size,
            "max_size": max_size,
            "utilization": size / max_size,
        }
