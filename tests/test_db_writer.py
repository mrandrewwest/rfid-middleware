"""Unit tests for DatabaseWriterStage.

Tests cover flush triggering, event conversion, back-pressure, retry/backoff,
graceful shutdown drain, stats, Prometheus counters, and terminal-stage behaviour.
No database is required — the repository is replaced with an AsyncMock.
"""

from __future__ import annotations

import asyncio
import time
from unittest.mock import AsyncMock, MagicMock

import pytest
from prometheus_client import REGISTRY

from rfid_middleware.database.exceptions import WriteError
from rfid_middleware.database.schemas import TagReadCreate
from rfid_middleware.pipeline.base import EnrichmentData
from rfid_middleware.pipeline.stages.db_writer import DatabaseWriterStage, DbWriterConfig
from tests.helpers import make_event


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _mock_repo() -> MagicMock:
    """Mock TagReadRepository with a fast bulk_insert that returns the record count."""
    repo = MagicMock()
    repo.bulk_insert = AsyncMock(side_effect=lambda records: len(records))
    return repo


def _make_stage(
    repo: MagicMock,
    *,
    batch_size: int = 5,
    flush_interval_seconds: float = 0.5,
    max_buffer_size: int = 50,
    retry_attempts: int = 3,
    retry_delay_seconds: float = 1.0,
) -> DatabaseWriterStage:
    return DatabaseWriterStage(
        config=DbWriterConfig(
            batch_size=batch_size,
            flush_interval_seconds=flush_interval_seconds,
            max_buffer_size=max_buffer_size,
            retry_attempts=retry_attempts,
            retry_delay_seconds=retry_delay_seconds,
        ),
        repository=repo,
    )


# ---------------------------------------------------------------------------
# Basic write flow
# ---------------------------------------------------------------------------


class TestBasicWriteFlow:
    """Flush triggers: batch-size and time-based."""

    async def test_exactly_batch_size_events_flushed_in_one_call(self) -> None:
        """Exactly batch_size events result in a single bulk_insert call."""
        repo = _mock_repo()
        stage = _make_stage(repo)
        await stage.start()
        try:
            await stage.process([make_event() for _ in range(5)])
            await asyncio.sleep(1.2)

            repo.bulk_insert.assert_called_once()
            records = repo.bulk_insert.call_args[0][0]
            assert len(records) == 5
            assert stage._stats.written == 5
        finally:
            await stage.stop()

    async def test_below_batch_size_still_flushed_eventually(self) -> None:
        """3 events (< batch_size=5) are flushed as a single batch."""
        repo = _mock_repo()
        stage = _make_stage(repo)
        await stage.start()
        try:
            await stage.process([make_event() for _ in range(3)])
            await asyncio.sleep(1.2)

            assert stage._stats.written == 3
            records = repo.bulk_insert.call_args[0][0]
            assert len(records) == 3
        finally:
            await stage.stop()

    async def test_twelve_events_split_across_multiple_batches(self) -> None:
        """12 events with batch_size=5 require at least 2 bulk_insert calls."""
        repo = _mock_repo()
        stage = _make_stage(repo)
        await stage.start()
        try:
            await stage.process([make_event() for _ in range(12)])
            await asyncio.sleep(2.5)

            assert stage._stats.written == 12
            assert repo.bulk_insert.call_count >= 2
            # Each individual call must respect batch_size.
            for c in repo.bulk_insert.call_args_list:
                assert len(c[0][0]) <= 5
        finally:
            await stage.stop()

    async def test_process_stats_received_increments_for_each_event(self) -> None:
        """_stats.received equals the number of events passed to process()."""
        repo = _mock_repo()
        stage = _make_stage(repo)
        await stage.start()
        try:
            await stage.process([make_event() for _ in range(7)])
            assert stage._stats.received == 7
        finally:
            await stage.stop()


# ---------------------------------------------------------------------------
# Event conversion and field denormalization
# ---------------------------------------------------------------------------


class TestEventConversion:
    """TagReadEvent → TagReadCreate field mapping."""

    async def test_enriched_event_populates_denormalized_fields(self) -> None:
        """Enrichment data is extracted into sku, product_name, category, enrichment_data."""
        repo = _mock_repo()
        stage = _make_stage(repo)
        await stage.start()
        try:
            event = make_event(epc="E28011700000000000000001")
            event.enrichment = EnrichmentData(
                sku="SKU-WIDGET",
                product_name="Widget Pro",
                category="electronics",
                description="A fine widget",
                metadata={"color": "blue"},
            )
            await stage.process([event])
            await asyncio.sleep(1.2)

            record: TagReadCreate = repo.bulk_insert.call_args[0][0][0]
            assert record.sku == "SKU-WIDGET"
            assert record.product_name == "Widget Pro"
            assert record.category == "electronics"
            assert record.enrichment_data is not None
            assert record.enrichment_data["sku"] == "SKU-WIDGET"
            assert record.enrichment_data["metadata"] == {"color": "blue"}
        finally:
            await stage.stop()

    async def test_unenriched_event_has_null_denormalized_fields(self) -> None:
        """Events with no enrichment produce null sku/product_name/category."""
        repo = _mock_repo()
        stage = _make_stage(repo)
        await stage.start()
        try:
            event = make_event()
            assert event.enrichment is None
            await stage.process([event])
            await asyncio.sleep(1.2)

            record: TagReadCreate = repo.bulk_insert.call_args[0][0][0]
            assert record.sku is None
            assert record.product_name is None
            assert record.category is None
            assert record.enrichment_data is None
        finally:
            await stage.stop()

    async def test_event_core_fields_correctly_mapped(self) -> None:
        """epc, reader_name, antenna_port, rssi, read_timestamp are forwarded correctly."""
        repo = _mock_repo()
        stage = _make_stage(repo)
        await stage.start()
        try:
            event = make_event(
                epc="E280AABBCCDDEEFF00001234",
                reader_name="dock-reader-1",
                antenna_port=3,
                rssi=-62.5,
            )
            await stage.process([event])
            await asyncio.sleep(1.2)

            record: TagReadCreate = repo.bulk_insert.call_args[0][0][0]
            assert record.epc == "E280AABBCCDDEEFF00001234"
            assert record.reader_name == "dock-reader-1"
            assert record.antenna_port == 3
            assert record.rssi == -62.5
        finally:
            await stage.stop()

    async def test_zone_attribute_forwarded_when_set_on_event(self) -> None:
        """zone from a future aggregation stage is forwarded via getattr guard."""
        repo = _mock_repo()
        stage = _make_stage(repo)
        await stage.start()
        try:
            event = make_event()
            # Simulate the aggregation stage setting zone as a dynamic attribute.
            object.__setattr__(event, "zone", "warehouse-a")
            await stage.process([event])
            await asyncio.sleep(1.2)

            record: TagReadCreate = repo.bulk_insert.call_args[0][0][0]
            assert record.zone == "warehouse-a"
        finally:
            await stage.stop()


# ---------------------------------------------------------------------------
# Back-pressure
# ---------------------------------------------------------------------------


class TestBackPressure:
    """Buffer back-pressure — process() blocks and increments the counter."""

    async def test_backpressure_events_incremented_when_buffer_full(self) -> None:
        """backpressure_events increments when buffer.full() returns True on arrival.

        asyncio.Queue.put() calls self.full() twice per put: once in process()'s
        explicit check (which must see True to fire the counter) and once inside
        Queue.put()'s own ``while self.full():`` guard (which must see False so
        put() returns immediately without blocking).  side_effect=[True, False]
        satisfies both calls for a single event.
        """
        from unittest.mock import MagicMock

        repo = _mock_repo()
        stage = _make_stage(repo)
        await stage.start()
        try:
            # asyncio.Queue calls full() three times per successful put():
            #   call 1: process()'s explicit `if self._buffer.full():` check
            #           → True: fires backpressure_events counter
            #   call 2: Queue.put()'s `while self.full():` guard
            #           → False: exits the loop without suspending
            #   call 3: Queue.put_nowait()'s `if self.full():` guard
            #           → False: does not raise QueueFull
            stage._buffer.full = MagicMock(side_effect=[True, False, False])  # type: ignore[method-assign]
            await stage.process([make_event()])
            del stage._buffer.full
            assert stage._stats.backpressure_events == 1
        finally:
            await stage.stop()

    async def test_get_buffer_usage_returns_correct_structure(self) -> None:
        """get_buffer_usage() returns size, max_size, and utilization."""
        repo = _mock_repo()
        stage = DatabaseWriterStage(
            config=DbWriterConfig(
                batch_size=5,
                flush_interval_seconds=10.0,
                max_buffer_size=50,
            ),
            repository=repo,
        )
        usage_before = stage.get_buffer_usage()
        assert usage_before["size"] == 0
        assert usage_before["max_size"] == 50
        assert usage_before["utilization"] == 0.0

        template = TagReadCreate.from_tag_read_event(make_event())
        for _ in range(3):
            stage._buffer.put_nowait(template)

        usage = stage.get_buffer_usage()
        assert usage["size"] == 3
        assert usage["max_size"] == 50
        assert abs(usage["utilization"] - 3 / 50) < 1e-9


# ---------------------------------------------------------------------------
# Retry behaviour
# ---------------------------------------------------------------------------


class TestRetryBehavior:
    """write failure → retry → eventual success or drop."""

    async def test_single_transient_failure_retried_and_succeeds(self) -> None:
        """A failure on the first attempt triggers a retry; write succeeds on attempt 2."""
        call_count = 0

        async def _flaky(records: list) -> int:
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise WriteError("transient", original=Exception("db blip"), record_count=5)
            return len(records)

        repo = MagicMock()
        repo.bulk_insert = AsyncMock(side_effect=_flaky)
        stage = _make_stage(repo, retry_delay_seconds=0.05)
        await stage.start()
        try:
            await stage.process([make_event() for _ in range(5)])
            await asyncio.sleep(2.0)

            assert stage._stats.retries >= 1
            assert stage._stats.written == 5
            assert stage._stats.dropped == 0
        finally:
            await stage.stop()

    async def test_persistent_failure_drops_batch_after_all_retries(self) -> None:
        """All retry attempts fail → batch is dropped and counted in _stats.dropped."""
        repo = MagicMock()
        repo.bulk_insert = AsyncMock(
            side_effect=WriteError("persistent", original=Exception("no db"), record_count=5)
        )
        stage = _make_stage(repo, retry_attempts=2, retry_delay_seconds=0.05)
        await stage.start()
        try:
            await stage.process([make_event() for _ in range(5)])
            # Wait for initial attempt + 2 retries: 0.05 + 0.10 = 0.15s, plus buffer.
            await asyncio.sleep(2.0)

            assert stage._stats.dropped == 5
            assert stage._stats.batches_failed == 1
            assert stage._stats.written == 0
            assert stage._stats.retries == 2  # matches retry_attempts
        finally:
            await stage.stop()

    async def test_exponential_backoff_delays_between_retries(self) -> None:
        """Retry delays follow the 2^attempt * retry_delay_seconds schedule."""
        insert_times: list[float] = []

        async def _always_fail(records: list) -> int:
            insert_times.append(time.monotonic())
            raise WriteError("always", original=Exception(), record_count=len(records))

        repo = MagicMock()
        repo.bulk_insert = AsyncMock(side_effect=_always_fail)
        retry_delay = 0.1
        stage = _make_stage(repo, retry_attempts=3, retry_delay_seconds=retry_delay)
        await stage.start()
        try:
            await stage.process([make_event() for _ in range(5)])
            # Total sleep: 0.1 + 0.2 + 0.4 = 0.7s; add flush_interval + margin.
            await asyncio.sleep(3.0)

            assert stage._stats.retries == 3
            assert stage._stats.dropped == 5
            # Verify gaps between attempts are approximately exponential.
            if len(insert_times) >= 2:
                gap1 = insert_times[1] - insert_times[0]
                assert gap1 >= retry_delay * 0.8, f"gap1={gap1:.3f}s < expected ~{retry_delay}"
            if len(insert_times) >= 3:
                gap2 = insert_times[2] - insert_times[1]
                assert gap2 >= retry_delay * 2 * 0.8, f"gap2={gap2:.3f}s < expected ~{retry_delay * 2}"
            if len(insert_times) >= 4:
                gap3 = insert_times[3] - insert_times[2]
                assert gap3 >= retry_delay * 4 * 0.8, f"gap3={gap3:.3f}s < expected ~{retry_delay * 4}"
        finally:
            await stage.stop()


# ---------------------------------------------------------------------------
# Graceful shutdown drain
# ---------------------------------------------------------------------------


class TestGracefulShutdown:
    """stop() must drain all buffered events before returning."""

    async def test_all_buffered_events_written_during_stop(self) -> None:
        """7 events that haven't flushed yet are written when stop() is called."""
        repo = _mock_repo()
        stage = _make_stage(repo)
        await stage.start()
        await stage.process([make_event() for _ in range(7)])
        # Call stop() immediately — flush loop may or may not have started.
        await stage.stop()

        assert stage._stats.written == 7

    async def test_stop_respects_batch_size_when_draining(self) -> None:
        """Shutdown drain writes in chunks of at most batch_size."""
        written_sizes: list[int] = []

        async def _capture(records: list) -> int:
            written_sizes.append(len(records))
            return len(records)

        repo = MagicMock()
        repo.bulk_insert = AsyncMock(side_effect=_capture)
        # Very long flush_interval so no automatic flushing happens during the test.
        stage = DatabaseWriterStage(
            config=DbWriterConfig(
                batch_size=5,
                flush_interval_seconds=60.0,
                max_buffer_size=50,
            ),
            repository=repo,
        )
        # Fill the buffer directly (bypass flush loop) then stop.
        template = TagReadCreate.from_tag_read_event(make_event())
        for _ in range(8):
            stage._buffer.put_nowait(template)

        await stage.stop()

        # All 8 events written.
        total = sum(written_sizes)
        assert total == 8
        # Each batch must be <= batch_size.
        for size in written_sizes:
            assert size <= 5

    async def test_stop_is_idempotent_when_buffer_already_empty(self) -> None:
        """Calling stop() on an empty buffer causes no errors."""
        repo = _mock_repo()
        stage = _make_stage(repo)
        await stage.start()
        await stage.stop()
        # No exception — and no spurious bulk_insert calls.
        repo.bulk_insert.assert_not_called()


# ---------------------------------------------------------------------------
# Stats and Prometheus metrics
# ---------------------------------------------------------------------------


class TestStatsAndMetrics:
    async def test_stats_invariant_received_equals_written_plus_dropped(self) -> None:
        """received == written + dropped at all times."""
        repo = _mock_repo()
        stage = _make_stage(repo)
        await stage.start()
        try:
            await stage.process([make_event() for _ in range(5)])
            await asyncio.sleep(1.2)
            s = stage.get_stats()
            assert s["received"] == s["written"] + s["dropped"]
        finally:
            await stage.stop()

    async def test_prometheus_received_counter_increments(self) -> None:
        """db_writer_received_total increments by the number of events processed."""
        repo = _mock_repo()
        stage = _make_stage(repo)
        before = REGISTRY.get_sample_value("db_writer_received_total") or 0.0
        await stage.start()
        try:
            await stage.process([make_event() for _ in range(4)])
            after = REGISTRY.get_sample_value("db_writer_received_total") or 0.0
            assert after - before == 4
        finally:
            await stage.stop()

    async def test_prometheus_written_counter_increments_after_flush(self) -> None:
        """db_writer_written_total increments after a successful flush."""
        repo = _mock_repo()
        stage = _make_stage(repo)
        before = REGISTRY.get_sample_value("db_writer_written_total") or 0.0
        await stage.start()
        try:
            await stage.process([make_event() for _ in range(5)])
            await asyncio.sleep(1.2)
            after = REGISTRY.get_sample_value("db_writer_written_total") or 0.0
            assert after - before == 5
        finally:
            await stage.stop()

    async def test_prometheus_batches_success_counter_increments(self) -> None:
        """db_writer_batches_total[status=success] increments per successful flush."""
        repo = _mock_repo()
        stage = _make_stage(repo)
        before = (
            REGISTRY.get_sample_value("db_writer_batches_total", {"status": "success"}) or 0.0
        )
        await stage.start()
        try:
            await stage.process([make_event() for _ in range(5)])
            await asyncio.sleep(1.2)
            after = (
                REGISTRY.get_sample_value("db_writer_batches_total", {"status": "success"})
                or 0.0
            )
            assert after - before >= 1
        finally:
            await stage.stop()

    async def test_prometheus_dropped_counter_increments_on_batch_failure(self) -> None:
        """db_writer_dropped_total increments when a batch is permanently dropped."""
        repo = MagicMock()
        repo.bulk_insert = AsyncMock(
            side_effect=WriteError("fail", original=Exception(), record_count=5)
        )
        stage = _make_stage(repo, retry_attempts=1, retry_delay_seconds=0.05)
        before = REGISTRY.get_sample_value("db_writer_dropped_total") or 0.0
        await stage.start()
        try:
            await stage.process([make_event() for _ in range(5)])
            await asyncio.sleep(2.0)
            after = REGISTRY.get_sample_value("db_writer_dropped_total") or 0.0
            assert after - before == 5
        finally:
            await stage.stop()


# ---------------------------------------------------------------------------
# Terminal stage behaviour
# ---------------------------------------------------------------------------


class TestTerminalStageBehavior:
    """process() always returns [] — events are consumed, not passed downstream."""

    async def test_process_returns_empty_list_for_single_event(self) -> None:
        repo = _mock_repo()
        stage = _make_stage(repo)
        await stage.start()
        try:
            result = await stage.process([make_event()])
            assert result == []
        finally:
            await stage.stop()

    async def test_process_returns_empty_list_for_empty_input(self) -> None:
        repo = _mock_repo()
        stage = _make_stage(repo)
        await stage.start()
        try:
            result = await stage.process([])
            assert result == []
        finally:
            await stage.stop()

    async def test_process_returns_empty_list_for_many_events(self) -> None:
        repo = _mock_repo()
        stage = _make_stage(repo)
        await stage.start()
        try:
            result = await stage.process([make_event() for _ in range(20)])
            assert result == []
        finally:
            await stage.stop()
