"""Unit tests for WriteAheadLog.

Uses pytest's tmp_path fixture for isolated temporary directories.
No database required — bulk_insert is replaced with AsyncMock.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

from rfid_middleware.database.schemas import TagReadCreate
from rfid_middleware.pipeline.stages.db_writer import DatabaseWriterStage, DbWriterConfig
from rfid_middleware.pipeline.stages.wal import WriteAheadLog


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _record_dict(epc: str = "E28011700000021519A04BC8") -> dict:
    """Return a valid TagReadCreate-compatible dict for WAL serialisation tests."""
    return {
        "epc": epc,
        "tid": None,
        "reader_name": "test-reader",
        "antenna_port": 1,
        "rssi": -50.0,
        "phase_angle": None,
        "frequency": None,
        "read_timestamp": datetime.now(timezone.utc).isoformat(),
        "zone": None,
        "sku": None,
        "product_name": None,
        "category": None,
        "enrichment_data": None,
    }


def _fast_mock_repo() -> MagicMock:
    repo = MagicMock()
    repo.bulk_insert = AsyncMock(side_effect=lambda records: len(records))
    return repo


# ---------------------------------------------------------------------------
# Write and mark complete
# ---------------------------------------------------------------------------


class TestWriteAndComplete:
    async def test_write_creates_wal_file(self, tmp_path: Path) -> None:
        wal = WriteAheadLog(tmp_path)
        await wal.write("batch-001", [_record_dict()])
        assert (tmp_path / "batch-001.wal.json").exists()

    async def test_mark_complete_deletes_wal_file(self, tmp_path: Path) -> None:
        wal = WriteAheadLog(tmp_path)
        await wal.write("batch-002", [_record_dict()])
        await wal.mark_complete("batch-002")
        assert not (tmp_path / "batch-002.wal.json").exists()

    async def test_get_pending_empty_after_mark_complete(self, tmp_path: Path) -> None:
        wal = WriteAheadLog(tmp_path)
        await wal.write("batch-003", [_record_dict()])
        await wal.mark_complete("batch-003")
        assert await wal.get_pending() == []

    async def test_wal_file_contains_correct_json(self, tmp_path: Path) -> None:
        """Written file deserialises to the original records list."""
        wal = WriteAheadLog(tmp_path)
        rec = _record_dict("E280AABBCCDDEEFF00000001")
        await wal.write("batch-verify", [rec])
        raw = json.loads((tmp_path / "batch-verify.wal.json").read_text())
        assert len(raw) == 1
        assert raw[0]["epc"] == "E280AABBCCDDEEFF00000001"

    async def test_mark_complete_missing_ok_does_not_raise(self, tmp_path: Path) -> None:
        """mark_complete on a file that doesn't exist is silently ignored."""
        wal = WriteAheadLog(tmp_path)
        await wal.mark_complete("does-not-exist")  # must not raise


# ---------------------------------------------------------------------------
# Pending batch discovery
# ---------------------------------------------------------------------------


class TestGetPending:
    async def test_unfinished_batch_appears_in_pending(self, tmp_path: Path) -> None:
        wal = WriteAheadLog(tmp_path)
        await wal.write("unfinished-001", [_record_dict("E280000000000000000000AA")])

        pending = await wal.get_pending()

        assert len(pending) == 1
        batch_id, records = pending[0]
        assert batch_id == "unfinished-001"
        assert records[0]["epc"] == "E280000000000000000000AA"

    async def test_three_unfinished_batches_all_in_pending(self, tmp_path: Path) -> None:
        wal = WriteAheadLog(tmp_path)
        for i in range(3):
            await wal.write(f"multi-{i:03d}", [_record_dict()])

        pending = await wal.get_pending()
        assert len(pending) == 3

    async def test_pending_returned_in_sorted_filename_order(self, tmp_path: Path) -> None:
        """Older batches (sorted by filename) are first — ensures FIFO replay."""
        wal = WriteAheadLog(tmp_path)
        await wal.write("aaa-first", [_record_dict()])
        await wal.write("bbb-second", [_record_dict()])
        await wal.write("ccc-third", [_record_dict()])

        pending = await wal.get_pending()
        ids = [p[0] for p in pending]
        assert ids == ["aaa-first", "bbb-second", "ccc-third"]

    async def test_only_unfinished_batches_in_pending(self, tmp_path: Path) -> None:
        """Completed (marked) batches are excluded from pending results."""
        wal = WriteAheadLog(tmp_path)
        await wal.write("keep-001", [_record_dict()])
        await wal.write("done-002", [_record_dict()])
        await wal.mark_complete("done-002")

        pending = await wal.get_pending()
        ids = [p[0] for p in pending]
        assert ids == ["keep-001"]
        assert "done-002" not in ids


# ---------------------------------------------------------------------------
# Replay
# ---------------------------------------------------------------------------


class TestReplay:
    async def test_replay_calls_bulk_insert_for_each_pending_batch(
        self, tmp_path: Path
    ) -> None:
        wal = WriteAheadLog(tmp_path)
        await wal.write("replay-a", [_record_dict(), _record_dict()])
        await wal.write("replay-b", [_record_dict()])

        repo = _fast_mock_repo()
        replayed = await wal.replay(repo)

        assert replayed == 3
        assert repo.bulk_insert.call_count == 2

    async def test_replay_deletes_wal_files_on_success(self, tmp_path: Path) -> None:
        wal = WriteAheadLog(tmp_path)
        await wal.write("cleanup-a", [_record_dict()])
        await wal.write("cleanup-b", [_record_dict()])

        repo = _fast_mock_repo()
        await wal.replay(repo)

        assert list(tmp_path.glob("*.wal.json")) == []

    async def test_replay_leaves_wal_file_on_insert_failure(self, tmp_path: Path) -> None:
        wal = WriteAheadLog(tmp_path)
        await wal.write("fail-001", [_record_dict()])

        repo = MagicMock()
        repo.bulk_insert = AsyncMock(side_effect=Exception("DB unavailable"))
        replayed = await wal.replay(repo)

        assert replayed == 0
        assert (tmp_path / "fail-001.wal.json").exists()

    async def test_replay_continues_after_one_batch_fails(self, tmp_path: Path) -> None:
        """A failed batch is left on disk; subsequent batches still replay."""
        wal = WriteAheadLog(tmp_path)
        await wal.write("aaa-fail", [_record_dict()])
        await wal.write("bbb-ok", [_record_dict()])

        call_count = 0

        async def _selective_fail(records: list) -> int:
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise Exception("first always fails")
            return len(records)

        repo = MagicMock()
        repo.bulk_insert = AsyncMock(side_effect=_selective_fail)
        replayed = await wal.replay(repo)

        assert replayed == 1  # second batch succeeded
        assert (tmp_path / "aaa-fail.wal.json").exists()
        assert not (tmp_path / "bbb-ok.wal.json").exists()

    async def test_replay_passes_correct_epc_to_bulk_insert(self, tmp_path: Path) -> None:
        """Records are deserialised faithfully and passed to bulk_insert."""
        wal = WriteAheadLog(tmp_path)
        await wal.write("check-001", [_record_dict("E280DEADBEEFCAFE00000099")])

        captured: list[list[TagReadCreate]] = []

        async def _capture(records: list) -> int:
            captured.append(list(records))
            return len(records)

        repo = MagicMock()
        repo.bulk_insert = AsyncMock(side_effect=_capture)
        await wal.replay(repo)

        assert len(captured) == 1
        assert captured[0][0].epc == "E280DEADBEEFCAFE00000099"

    async def test_replay_returns_zero_for_empty_directory(self, tmp_path: Path) -> None:
        wal = WriteAheadLog(tmp_path)
        repo = _fast_mock_repo()
        assert await wal.replay(repo) == 0
        repo.bulk_insert.assert_not_called()


# ---------------------------------------------------------------------------
# Edge cases
# ---------------------------------------------------------------------------


class TestEdgeCases:
    async def test_corrupt_wal_file_skipped_in_get_pending(self, tmp_path: Path) -> None:
        """A file with invalid JSON is skipped; get_pending() does not raise."""
        (tmp_path / "corrupt.wal.json").write_text("not { valid [ json")

        wal = WriteAheadLog(tmp_path)
        pending = await wal.get_pending()
        # Corrupt file is skipped — no entries returned.
        assert pending == []

    async def test_corrupt_wal_file_skipped_in_replay(self, tmp_path: Path) -> None:
        """Corrupt file in WAL directory does not prevent other batches from replaying."""
        (tmp_path / "aaa-corrupt.wal.json").write_text("INVALID")
        wal = WriteAheadLog(tmp_path)
        await wal.write("bbb-good", [_record_dict()])

        repo = _fast_mock_repo()
        replayed = await wal.replay(repo)

        # Good batch is replayed; corrupt file contributes 0.
        assert replayed == 1

    async def test_get_pending_empty_on_empty_directory(self, tmp_path: Path) -> None:
        wal = WriteAheadLog(tmp_path)
        assert await wal.get_pending() == []

    async def test_replay_empty_on_empty_directory(self, tmp_path: Path) -> None:
        wal = WriteAheadLog(tmp_path)
        repo = _fast_mock_repo()
        assert await wal.replay(repo) == 0

    async def test_stage_creates_wal_directory_on_start(self, tmp_path: Path) -> None:
        """DatabaseWriterStage creates the WAL directory when enable_wal=True."""
        wal_dir = tmp_path / "nested" / "wal"
        assert not wal_dir.exists()

        repo = _fast_mock_repo()
        stage = DatabaseWriterStage(
            config=DbWriterConfig(
                batch_size=5,
                flush_interval_seconds=0.5,
                max_buffer_size=50,
                enable_wal=True,
                wal_directory=str(wal_dir),
            ),
            repository=repo,
        )
        await stage.start()
        await stage.stop()

        assert wal_dir.exists()

    async def test_write_multiple_records_per_batch(self, tmp_path: Path) -> None:
        """Multiple records in a single WAL file are all returned by get_pending."""
        wal = WriteAheadLog(tmp_path)
        records = [_record_dict(f"E280{i:020X}") for i in range(5)]
        await wal.write("multi-rec", records)

        pending = await wal.get_pending()
        assert len(pending) == 1
        assert len(pending[0][1]) == 5
