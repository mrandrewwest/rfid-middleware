"""Benchmark for DeduplicationStage — validates throughput and memory footprint.

Run with:
    python -m tests.benchmarks.bench_dedup
"""

from __future__ import annotations

import asyncio
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

# Make the package importable when running as a script without a prior `pip install -e .`
sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent / "src"))

from rfid_middleware.pipeline.base import TagReadEvent
from rfid_middleware.pipeline.stages.dedup import DedupConfig, DeduplicationStage

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
N_UNIQUE = 10_000       # events for benchmarks 1 & 2
DUP_BASE = 100          # unique events for the duplicate-heavy benchmark
DUP_CYCLES = 100        # how many times to re-submit those 100 events
MEM_N = 100_000         # unique keys to push into state for the memory benchmark
MEM_BATCH = 1_000       # generation batch size (avoids one giant list in memory)
THROUGHPUT_TARGET = 100_000  # events/sec — minimum acceptable rate


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_event(i: int) -> TagReadEvent:
    """Create a unique TagReadEvent for the given index."""
    # EPC: 4-char prefix + 20-char index = 24 hex chars (12 bytes)
    # TID: Monza R6-P prefix + 16-char index = 24 hex chars
    return TagReadEvent(
        epc=f"E280{i:020X}",
        tid=f"E2821035{i:016X}",
        antenna_port=1,
        rssi=-60.0,
        reader_name="bench-reader-1",
        timestamp=datetime(2024, 1, 1, tzinfo=timezone.utc),
    )


def _fmt(n: float) -> str:
    return f"{n:,.0f}"


def _pass_fail(rate: float) -> str:
    return "[PASS]" if rate >= THROUGHPUT_TARGET else "[FAIL]"


def _hr() -> None:
    print("=" * 62)


# ---------------------------------------------------------------------------
# Benchmark 1 — Unique reads throughput
# ---------------------------------------------------------------------------

async def bench_unique_reads(events: list[TagReadEvent]) -> float:
    """Process 10,000 unique events in a single batch. Returns elapsed seconds."""
    stage = DeduplicationStage(DedupConfig())
    start = time.perf_counter()
    await stage.process(events)
    return time.perf_counter() - start


# ---------------------------------------------------------------------------
# Benchmark 2 — Duplicate-heavy throughput
# ---------------------------------------------------------------------------

async def bench_duplicate_heavy(base_events: list[TagReadEvent]) -> float:
    """Cycle through DUP_BASE events DUP_CYCLES times. Returns elapsed seconds.

    First pass: all events are new → written to state.
    Subsequent passes: all events are within the window → suppressed (dict get + compare).
    """
    stage = DeduplicationStage(DedupConfig())
    start = time.perf_counter()
    for _ in range(DUP_CYCLES):
        await stage.process(base_events)
    return time.perf_counter() - start


# ---------------------------------------------------------------------------
# Benchmark 3 — Memory footprint
# ---------------------------------------------------------------------------

async def bench_memory() -> tuple[int, int, int]:
    """Push MEM_N unique keys into state, return (key_count, shallow_bytes, total_est_bytes).

    Events are generated in batches to avoid allocating a single 100k-element list.
    sys.getsizeof on the dict is the shallow size (dict hash table overhead).
    The total estimate adds per-key string sizes and float value sizes.
    """
    stage = DeduplicationStage(DedupConfig())
    for batch_start in range(0, MEM_N, MEM_BATCH):
        batch = [_make_event(batch_start + j) for j in range(MEM_BATCH)]
        await stage.process(batch)

    state = stage._state
    key_count = len(state)
    shallow_bytes = sys.getsizeof(state)

    # Estimate total: dict table + one key string + one float per entry
    # Sample a single key to get its string size (all keys have the same length)
    sample_key = next(iter(state))
    key_str_size = sys.getsizeof(sample_key)
    float_size = sys.getsizeof(0.0)
    total_est = shallow_bytes + key_count * (key_str_size + float_size)

    return key_count, shallow_bytes, total_est


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

async def main() -> None:
    print("\nPre-generating test events...", flush=True)
    events_10k = [_make_event(i) for i in range(N_UNIQUE)]
    events_100 = events_10k[:DUP_BASE]

    _hr()
    print("Deduplication Stage Benchmark")
    _hr()

    # --- Benchmark 1 ---
    elapsed1 = await bench_unique_reads(events_10k)
    rate1 = N_UNIQUE / elapsed1
    print(f"\nBenchmark 1 -- Unique reads throughput")
    print(f"  Events:   {_fmt(N_UNIQUE)}")
    print(f"  Elapsed:  {elapsed1:.4f} s")
    print(f"  Rate:     {_fmt(rate1)} events/sec")
    print(f"  Target:   > {_fmt(THROUGHPUT_TARGET)} events/sec  {_pass_fail(rate1)}")

    # --- Benchmark 2 ---
    total2 = DUP_BASE * DUP_CYCLES
    elapsed2 = await bench_duplicate_heavy(events_100)
    rate2 = total2 / elapsed2
    print(f"\nBenchmark 2 -- Duplicate-heavy throughput")
    print(f"  Events:   {_fmt(total2)}  ({DUP_BASE} unique x {DUP_CYCLES} cycles)")
    print(f"  Elapsed:  {elapsed2:.4f} s")
    print(f"  Rate:     {_fmt(rate2)} events/sec")
    print(f"  Target:   > {_fmt(THROUGHPUT_TARGET)} events/sec  {_pass_fail(rate2)}")

    # --- Benchmark 3 ---
    key_count, shallow_bytes, total_est = await bench_memory()
    print(f"\nBenchmark 3 -- Memory footprint ({_fmt(MEM_N)} unique keys)")
    print(f"  Keys in _state:   {_fmt(key_count)}")
    print(f"  Dict (shallow):   {_fmt(shallow_bytes)} bytes  ({shallow_bytes / 1024:.1f} KB)")
    print(f"  Total estimate:   {_fmt(total_est)} bytes  ({total_est / 1024 / 1024:.2f} MB)")
    print(f"  (includes key strings + float values per entry)")

    _hr()


if __name__ == "__main__":
    asyncio.run(main())
