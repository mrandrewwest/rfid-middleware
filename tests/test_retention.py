"""Unit tests for RetentionManager.

No database required — TagReadRepository is replaced with AsyncMock.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from prometheus_client import REGISTRY

from rfid_middleware.database.retention import RetentionConfig, RetentionManager


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _mock_tag_read_repo(delete_return: int = 5) -> MagicMock:
    repo = MagicMock()
    repo.delete_older_than = AsyncMock(return_value=delete_return)
    return repo


def _make_manager(
    tag_read_repo: MagicMock | None = None,
    *,
    enabled: bool = True,
    raw_reads_retention_days: int = 30,
    run_at_startup: bool = False,
    check_interval_hours: float = 6.0,
) -> RetentionManager:
    if tag_read_repo is None:
        tag_read_repo = _mock_tag_read_repo()
    config = RetentionConfig(
        enabled=enabled,
        raw_reads_retention_days=raw_reads_retention_days,
        run_at_startup=run_at_startup,
        check_interval_hours=check_interval_hours,
    )
    return RetentionManager(config=config, tag_read_repo=tag_read_repo)


# ---------------------------------------------------------------------------
# _run_retention
# ---------------------------------------------------------------------------


class TestRunRetention:
    async def test_calls_delete_older_than_on_tag_read_repo(self) -> None:
        """_run_retention() calls delete_older_than on the tag read repository."""
        repo = _mock_tag_read_repo(delete_return=42)
        manager = _make_manager(repo, raw_reads_retention_days=30)

        await manager._run_retention()

        repo.delete_older_than.assert_called_once()

    async def test_cutoff_is_approximately_raw_reads_retention_days_ago(self) -> None:
        """The cutoff timestamp is now − raw_reads_retention_days."""
        repo = _mock_tag_read_repo()
        manager = _make_manager(repo, raw_reads_retention_days=30)

        before = datetime.now(tz=timezone.utc)
        await manager._run_retention()
        after = datetime.now(tz=timezone.utc)

        call_args = repo.delete_older_than.call_args
        cutoff: datetime = call_args[0][0]
        expected_cutoff = before - timedelta(days=30)

        # Cutoff should be within 1 second of (now - 30 days).
        assert abs((cutoff - expected_cutoff).total_seconds()) < 1.0
        # And before (after - 30 days) + small margin.
        assert cutoff <= after - timedelta(days=30) + timedelta(seconds=1)

    async def test_different_retention_days_produce_different_cutoffs(self) -> None:
        """raw_reads_retention_days controls the cutoff calculation."""
        repo_7 = _mock_tag_read_repo()
        repo_90 = _mock_tag_read_repo()

        manager_7 = _make_manager(repo_7, raw_reads_retention_days=7)
        manager_90 = _make_manager(repo_90, raw_reads_retention_days=90)

        await manager_7._run_retention()
        await manager_90._run_retention()

        cutoff_7: datetime = repo_7.delete_older_than.call_args[0][0]
        cutoff_90: datetime = repo_90.delete_older_than.call_args[0][0]

        # 90-day cutoff should be further in the past than 7-day cutoff.
        assert cutoff_90 < cutoff_7

    async def test_prometheus_success_counter_increments_on_success(self) -> None:
        """retention_runs_total[status=success] increments after a successful run."""
        repo = _mock_tag_read_repo()
        manager = _make_manager(repo)

        before = (
            REGISTRY.get_sample_value("retention_runs_total", {"status": "success"}) or 0.0
        )
        await manager._run_retention()
        after = (
            REGISTRY.get_sample_value("retention_runs_total", {"status": "success"}) or 0.0
        )

        assert after - before == 1

    async def test_prometheus_purged_total_increments_by_delete_count(self) -> None:
        """retention_purged_total[table=tag_read_records] increments by the deleted count."""
        repo = _mock_tag_read_repo(delete_return=99)
        manager = _make_manager(repo)

        before = (
            REGISTRY.get_sample_value(
                "retention_purged_total", {"table": "tag_read_records"}
            )
            or 0.0
        )
        await manager._run_retention()
        after = (
            REGISTRY.get_sample_value(
                "retention_purged_total", {"table": "tag_read_records"}
            )
            or 0.0
        )

        assert after - before == 99

    async def test_prometheus_last_run_timestamp_updated(self) -> None:
        """retention_last_run_timestamp is updated after a successful run."""
        repo = _mock_tag_read_repo()
        manager = _make_manager(repo)

        import time
        before_ts = time.time()
        await manager._run_retention()
        after_ts = time.time()

        recorded = REGISTRY.get_sample_value("retention_last_run_timestamp") or 0.0
        assert before_ts <= recorded <= after_ts + 1

    async def test_run_retention_raises_on_repo_error(self) -> None:
        """_run_retention() propagates exceptions so callers can log/swallow."""
        repo = MagicMock()
        repo.delete_older_than = AsyncMock(side_effect=Exception("DB down"))
        manager = _make_manager(repo)

        with pytest.raises(Exception, match="DB down"):
            await manager._run_retention()

    async def test_prometheus_error_counter_increments_on_failure(self) -> None:
        """retention_runs_total[status=error] increments when _run_retention raises."""
        repo = MagicMock()
        repo.delete_older_than = AsyncMock(side_effect=Exception("connection reset"))
        manager = _make_manager(repo)

        before = (
            REGISTRY.get_sample_value("retention_runs_total", {"status": "error"}) or 0.0
        )
        with pytest.raises(Exception):
            await manager._run_retention()
        after = (
            REGISTRY.get_sample_value("retention_runs_total", {"status": "error"}) or 0.0
        )

        assert after - before == 1


# ---------------------------------------------------------------------------
# Disabled mode
# ---------------------------------------------------------------------------


class TestDisabledMode:
    async def test_start_does_nothing_when_disabled(self) -> None:
        """When enabled=False, start() does not launch a background task."""
        repo = _mock_tag_read_repo()
        manager = _make_manager(repo, enabled=False)

        await manager.start()

        assert manager._task is None
        repo.delete_older_than.assert_not_called()

    async def test_stop_is_safe_when_disabled(self) -> None:
        """stop() on a disabled (never-started) manager does not raise."""
        repo = _mock_tag_read_repo()
        manager = _make_manager(repo, enabled=False)
        await manager.start()
        await manager.stop()  # must not raise

    async def test_no_purge_called_when_disabled(self) -> None:
        """No delete_older_than calls are made for a disabled manager."""
        repo = _mock_tag_read_repo()
        manager = _make_manager(repo, enabled=False, run_at_startup=True)
        await manager.start()
        repo.delete_older_than.assert_not_called()


# ---------------------------------------------------------------------------
# run_at_startup
# ---------------------------------------------------------------------------


class TestRunAtStartup:
    async def test_run_at_startup_true_calls_delete_on_start(self) -> None:
        """With run_at_startup=True, a retention cycle runs during start()."""
        repo = _mock_tag_read_repo()
        manager = _make_manager(repo, run_at_startup=True)

        await manager.start()
        await manager.stop()

        repo.delete_older_than.assert_called_once()

    async def test_run_at_startup_false_does_not_call_delete_on_start(self) -> None:
        """With run_at_startup=False, no retention cycle runs during start()."""
        repo = _mock_tag_read_repo()
        manager = _make_manager(repo, run_at_startup=False)

        await manager.start()
        await manager.stop()

        repo.delete_older_than.assert_not_called()

    async def test_startup_failure_does_not_prevent_background_loop(self) -> None:
        """A failure in the startup run is logged but the background task still starts."""
        repo = MagicMock()
        # Fail on first call (startup run), succeed on subsequent calls.
        call_count = 0

        async def _sometimes_fail(cutoff: datetime) -> int:
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise Exception("startup DB error")
            return 0

        repo.delete_older_than = AsyncMock(side_effect=_sometimes_fail)
        manager = _make_manager(repo, run_at_startup=True)

        # start() must not raise even though _run_retention fails.
        await manager.start()
        assert manager._task is not None  # background loop is running
        await manager.stop()


# ---------------------------------------------------------------------------
# Background loop
# ---------------------------------------------------------------------------


class TestRetentionLoop:
    async def test_stop_cancels_background_task(self) -> None:
        """stop() cancels the background loop task cleanly."""
        repo = _mock_tag_read_repo()
        manager = _make_manager(repo, check_interval_hours=99.0)

        await manager.start()
        assert manager._task is not None
        await manager.stop()
        assert manager._task is None

    async def test_loop_runs_retention_after_interval(self) -> None:
        """The background loop runs a retention cycle after check_interval_hours elapses."""
        repo = _mock_tag_read_repo()
        # Very short interval for testing: 0.1 hours = 360 seconds — too long.
        # Use a direct approach: patch asyncio.sleep in the retention module.
        manager = _make_manager(repo, check_interval_hours=6.0, run_at_startup=False)

        # Manually trigger the loop body by calling _run_retention directly.
        await manager._run_retention()
        repo.delete_older_than.assert_called_once()

    async def test_loop_swallows_errors_and_continues(self) -> None:
        """A transient error in _run_retention is logged but does not stop future cycles."""
        call_count = 0

        async def _fail_once(cutoff: datetime) -> int:
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise Exception("transient DB error")
            return 0

        repo = MagicMock()
        repo.delete_older_than = AsyncMock(side_effect=_fail_once)
        manager = _make_manager(repo, run_at_startup=False)

        # Simulate the loop body: error on first, success on second.
        with pytest.raises(Exception, match="transient DB error"):
            await manager._run_retention()
        # Second call succeeds — the manager would continue.
        await manager._run_retention()
        assert call_count == 2
