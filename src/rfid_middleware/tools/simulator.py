"""Tag read simulator — publishes realistic fake Impinj R700 MQTT events.

Run via: python -m rfid_middleware.tools.cli
"""

from __future__ import annotations

import asyncio
import json
import math
import random
import secrets
import time
from datetime import datetime, timezone
from typing import NamedTuple

import aiomqtt
import structlog
from pydantic import BaseModel, Field

__all__ = ["TagSimulatorConfig", "TagPopulation", "SimTag", "TagReadSimulator"]

# FCC UHF RFID band: 902.75 to 927.25 MHz in 0.5 MHz steps (50 channels).
_FCC_FREQUENCIES: list[float] = [round(902.75 + i * 0.5, 2) for i in range(50)]


class TagSimulatorConfig(BaseModel):
    """Configuration for the RFID tag read simulator."""

    broker_host: str = "localhost"
    broker_port: int = 1883
    reader_names: list[str] = Field(
        default_factory=lambda: ["sim-reader-01", "sim-reader-02"]
    )
    num_tags: int = 50
    reads_per_second: float = 100.0
    batch_size: int = 1
    antenna_ports: list[int] = Field(default_factory=lambda: [1, 2, 3, 4])
    rssi_range: tuple[float, float] = (-65.0, -25.0)
    duration_seconds: float | None = None
    epc_prefix: str = "E280"


class SimTag(NamedTuple):
    """A simulated RFID tag with a unique EPC and TID."""

    epc: str  # 24-char uppercase hex (96-bit EPC)
    tid: str  # 24-char uppercase hex (Monza R6-P TID format)


class TagPopulation:
    """Pre-generated pool of unique simulated RFID tags.

    Generates *num_tags* unique EPC/TID pairs at construction time.
    """

    def __init__(self, num_tags: int, epc_prefix: str = "E280") -> None:
        """Generate *num_tags* unique tags with the given EPC prefix."""
        self._tags: list[SimTag] = []
        self._generate(num_tags, epc_prefix)

    def _generate(self, num_tags: int, epc_prefix: str) -> None:
        # EPC: epc_prefix + random hex to fill 24 chars total.
        epc_remaining = 24 - len(epc_prefix)
        epc_suffix_bytes = math.ceil(epc_remaining / 2)

        # TID: "E2821035" (Impinj Monza R6-P: MDID E282, model 1035) + random hex.
        tid_prefix = "E2821035"
        tid_remaining = 24 - len(tid_prefix)
        tid_suffix_bytes = math.ceil(tid_remaining / 2)

        epcs: set[str] = set()
        tids: set[str] = set()

        while len(self._tags) < num_tags:
            epc = (epc_prefix + secrets.token_hex(epc_suffix_bytes).upper())[:24]
            tid = (tid_prefix + secrets.token_hex(tid_suffix_bytes).upper())[:24]

            if epc not in epcs and tid not in tids:
                epcs.add(epc)
                tids.add(tid)
                self._tags.append(SimTag(epc=epc, tid=tid))

    @property
    def tags(self) -> list[SimTag]:
        """All tags in the population."""
        return self._tags

    def random_tag(self) -> SimTag:
        """Return a random tag from the population."""
        return random.choice(self._tags)

    def random_tags(self, n: int) -> list[SimTag]:
        """Return *n* random tags with replacement (duplicates are possible)."""
        return [random.choice(self._tags) for _ in range(n)]


class TagReadSimulator:
    """Publishes simulated Impinj R700 tag read events to an MQTT broker.

    Mimics the exact JSON format produced by a physical R700, so the
    ingest pipeline processes simulated data identically to real reads.
    """

    def __init__(self, config: TagSimulatorConfig) -> None:
        self.config = config
        self._log = structlog.get_logger(__name__)
        self._task: asyncio.Task[None] | None = None
        self._total_messages: int = 0
        self._total_reads: int = 0

    def _build_single_payload(self, tag: SimTag, reader_name: str) -> dict:
        """Build one tag-read payload dict matching the R700 MQTT format."""
        return {
            "epc": tag.epc,
            "tid": tag.tid,
            "antennaPort": random.choice(self.config.antenna_ports),
            "rssi": round(
                random.uniform(self.config.rssi_range[0], self.config.rssi_range[1]), 1
            ),
            "phaseAngle": round(random.uniform(0.0, 360.0), 1),
            "frequency": random.choice(_FCC_FREQUENCIES),
            "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "readerName": reader_name,
            "gpiStates": [],
        }

    async def run(self) -> None:
        """Connect to the MQTT broker and publish simulated tag reads.

        Runs until *duration_seconds* elapses or the task is cancelled.
        """
        cfg = self.config

        # Delay between publish cycles keeps the aggregate rate on target:
        #   reads_per_cycle = readers × batch_size
        #   delay           = reads_per_cycle / reads_per_second
        reads_per_cycle = len(cfg.reader_names) * cfg.batch_size
        delay = reads_per_cycle / cfg.reads_per_second

        population = TagPopulation(cfg.num_tags, cfg.epc_prefix)

        self._log.info(
            "simulator_starting",
            broker=f"{cfg.broker_host}:{cfg.broker_port}",
            readers=len(cfg.reader_names),
            num_tags=cfg.num_tags,
            target_rate=cfg.reads_per_second,
            batch_size=cfg.batch_size,
            cycle_delay_s=round(delay, 4),
        )

        start_time = time.monotonic()
        last_status_time = start_time
        self._total_messages = 0
        self._total_reads = 0

        try:
            async with aiomqtt.Client(
                hostname=cfg.broker_host,
                port=cfg.broker_port,
                identifier="rfid-simulator",
            ) as client:
                while True:
                    now = time.monotonic()
                    elapsed = now - start_time

                    # Stop when the requested duration has elapsed.
                    if cfg.duration_seconds is not None and elapsed >= cfg.duration_seconds:
                        break

                    # Publish one batch per reader per cycle.
                    for reader_name in cfg.reader_names:
                        tags = population.random_tags(cfg.batch_size)
                        payloads = [
                            self._build_single_payload(t, reader_name) for t in tags
                        ]
                        topic = f"impinj/{reader_name}/tag_read"
                        if cfg.batch_size == 1:
                            payload_json = json.dumps(payloads[0])
                        else:
                            payload_json = json.dumps(payloads)

                        await client.publish(topic, payload=payload_json, qos=1)
                        self._total_messages += 1
                        self._total_reads += cfg.batch_size

                    # Emit a status log line every 10 seconds.
                    if now - last_status_time >= 10.0:
                        total_elapsed = now - start_time
                        rate = (
                            self._total_reads / total_elapsed if total_elapsed > 0 else 0.0
                        )
                        self._log.info(
                            "simulator_status",
                            total_messages=self._total_messages,
                            total_reads=self._total_reads,
                            rate_achieved=round(rate, 1),
                        )
                        last_status_time = now

                    await asyncio.sleep(delay)

        except asyncio.CancelledError:
            pass  # Normal shutdown via stop() or KeyboardInterrupt.

        runtime = time.monotonic() - start_time
        self._log.info(
            "simulator_done",
            total_messages=self._total_messages,
            total_reads=self._total_reads,
            runtime_s=round(runtime, 2),
        )

    async def start(self) -> None:
        """Launch the simulator as a background asyncio task."""
        self._log.info(
            "simulator_task_starting",
            broker=f"{self.config.broker_host}:{self.config.broker_port}",
        )
        self._task = asyncio.create_task(self.run())

    async def stop(self) -> None:
        """Cancel the background task and wait for it to finish cleanly."""
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._log.info(
            "simulator_stopped",
            total_messages=self._total_messages,
            total_reads=self._total_reads,
        )
