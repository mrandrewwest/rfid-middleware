"""Write-ahead log for crash recovery of in-flight database write batches."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import TYPE_CHECKING, Any

import structlog

if TYPE_CHECKING:
    from rfid_middleware.database.repositories.tag_reads import TagReadRepository

logger = structlog.get_logger(__name__)


class WriteAheadLog:
    """Simple crash-recovery mechanism using one JSON file per pending batch.

    Each batch is written to a ``.wal.json`` file *before* the database insert
    is attempted.  On a successful insert the file is deleted (``mark_complete``).
    On restart, any remaining files are replayed through the repository.

    Design note — file-per-batch vs append-only log:
    A file-per-batch makes recovery trivially simple: each file is an
    independent unit that either needs to be replayed or doesn't.  An
    append-only log would require a separate compaction step and is
    unnecessary for the modest write rates of this application.
    """

    def __init__(self, directory: Path) -> None:
        self._directory = directory
        self._log = structlog.get_logger(__name__)

    async def write(self, batch_id: str, records: list[dict[str, Any]]) -> None:
        """Serialise *records* to a WAL file before the database insert.

        Uses ``default=str`` so that datetime and other non-JSON-native types
        are safely stringified (Pydantic coerces them back on deserialization).
        """
        path = self._directory / f"{batch_id}.wal.json"
        payload = json.dumps(records, default=str)
        await asyncio.to_thread(path.write_text, payload)

    async def mark_complete(self, batch_id: str) -> None:
        """Delete the WAL file after a successful database insert."""
        path = self._directory / f"{batch_id}.wal.json"
        await asyncio.to_thread(path.unlink, missing_ok=True)

    async def get_pending(self) -> list[tuple[str, list[dict[str, Any]]]]:
        """Scan the WAL directory and return all unprocessed batches.

        Returns a list of ``(batch_id, records)`` tuples, sorted by filename
        so older batches are replayed first.  Unreadable files are skipped
        with a warning.
        """

        def _scan() -> list[tuple[str, list[dict[str, Any]]]]:
            pending: list[tuple[str, list[dict[str, Any]]]] = []
            for f in sorted(self._directory.glob("*.wal.json")):
                try:
                    batch_id = f.name.removesuffix(".wal.json")
                    records: list[dict[str, Any]] = json.loads(f.read_text())
                    pending.append((batch_id, records))
                except Exception:
                    self._log.warning("wal_file_unreadable", path=str(f), exc_info=True)
            return pending

        return await asyncio.to_thread(_scan)

    async def replay(self, repository: TagReadRepository) -> int:
        """Replay all pending WAL entries through *repository*.

        Inserts each batch via ``bulk_insert``.  On success the WAL file is
        deleted; on failure the file is left in place for manual recovery.

        Returns the total number of records successfully replayed.
        """
        from rfid_middleware.database.schemas import TagReadCreate

        pending = await self.get_pending()
        if not pending:
            return 0

        self._log.info("wal_replay_starting", pending_batches=len(pending))
        total = 0

        for batch_id, record_dicts in pending:
            try:
                records = [TagReadCreate(**d) for d in record_dicts]
                await repository.bulk_insert(records)
                await self.mark_complete(batch_id)
                total += len(records)
                self._log.info(
                    "wal_batch_replayed",
                    batch_id=batch_id,
                    count=len(records),
                )
            except Exception:
                self._log.error(
                    "wal_batch_replay_failed",
                    batch_id=batch_id,
                    record_count=len(record_dicts),
                    exc_info=True,
                )

        self._log.info("wal_replay_complete", total_replayed=total)
        return total
