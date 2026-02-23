"""Deduplication pipeline stage — suppresses repeated reads within a configurable time window."""

from __future__ import annotations

import asyncio
import time
from dataclasses import asdict, dataclass
from typing import Any

import structlog
from pydantic import BaseModel

from rfid_middleware.observability.metrics import (
    dedup_active_keys,
    dedup_prune_cycles_total,
    dedup_reads_passed_total,
    dedup_reads_received_total,
    dedup_reads_suppressed_total,
)
from rfid_middleware.pipeline.base import PipelineStage, TagReadEvent


class DedupConfig(BaseModel):
    """Configuration for the deduplication stage."""

    window_seconds: float = 5.0
    prune_interval_seconds: float = 30.0
    max_keys: int | None = None
    key_fields: list[str] = ["epc", "antenna_port", "reader_name"]


@dataclass
class DedupStats:
    received: int = 0
    passed: int = 0
    suppressed: int = 0


class DeduplicationStage(PipelineStage):
    """Suppresses duplicate tag reads within a sliding time window.

    Uses a monotonic-clock timestamp per dedup key so clock adjustments
    (NTP, DST) do not cause false suppressions or missed deduplication.
    """

    def __init__(self, config: DedupConfig, logger: Any | None = None) -> None:
        self.config = config
        self._log = logger or structlog.get_logger(__name__)
        self._state: dict[str, float] = {}
        self._prune_task: asyncio.Task | None = None
        self._stats = DedupStats()

    def _build_key(self, event: TagReadEvent) -> str:
        """Build the dedup key from configured fields, joined by '|'."""
        return "|".join(str(getattr(event, f, "")) for f in self.config.key_fields)

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        """Filter a batch of events, suppressing duplicates within the window."""
        now = time.monotonic()
        result: list[TagReadEvent] = []

        for event in events:
            self._stats.received += 1
            dedup_reads_received_total.inc()

            key = self._build_key(event)
            last_seen = self._state.get(key)

            if last_seen is not None and (now - last_seen) < self.config.window_seconds:
                # Seen within the window — suppress
                self._stats.suppressed += 1
                dedup_reads_suppressed_total.inc()
            else:
                # New or expired — pass through and record
                self._state[key] = now

                # Evict the oldest entry if the key cap is exceeded
                if self.config.max_keys is not None and len(self._state) > self.config.max_keys:
                    oldest_key = min(self._state, key=lambda k: self._state[k])
                    del self._state[oldest_key]
                    self._log.debug(
                        "dedup_key_evicted",
                        evicted_key=oldest_key,
                        state_size=len(self._state),
                    )

                self._stats.passed += 1
                dedup_reads_passed_total.inc()
                result.append(event)

        dedup_active_keys.set(len(self._state))
        return result

    async def start(self) -> None:
        """Start the background prune task."""
        self._prune_task = asyncio.create_task(self._prune_loop(), name="dedup_prune")
        self._log.info(
            "dedup_stage_started",
            window_seconds=self.config.window_seconds,
            prune_interval_seconds=self.config.prune_interval_seconds,
            max_keys=self.config.max_keys,
        )

    async def stop(self) -> None:
        """Cancel the prune task and log final statistics."""
        if self._prune_task is not None:
            self._prune_task.cancel()
            try:
                await self._prune_task
            except asyncio.CancelledError:
                pass

        self._log.info(
            "dedup_stage_stopped",
            received=self._stats.received,
            passed=self._stats.passed,
            suppressed=self._stats.suppressed,
        )

    async def _prune_loop(self) -> None:
        """Periodically remove expired entries from the dedup state dict."""
        try:
            while True:
                await asyncio.sleep(self.config.prune_interval_seconds)
                now = time.monotonic()

                expired = [
                    k
                    for k, last_seen in self._state.items()
                    if (now - last_seen) >= self.config.window_seconds
                ]
                for k in expired:
                    del self._state[k]

                dedup_active_keys.set(len(self._state))
                dedup_prune_cycles_total.inc()

                self._log.debug(
                    "dedup_pruned",
                    pruned=len(expired),
                    state_size=len(self._state),
                )
        except asyncio.CancelledError:
            raise

    def get_stats(self) -> dict[str, int]:
        """Return a copy of the current dedup statistics."""
        return asdict(self._stats)
