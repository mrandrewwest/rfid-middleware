"""Benchmark for EnrichmentStage — validates cache lookup throughput and refresh cost.

Run with:
    python -m tests.benchmarks.bench_enrichment
"""

from __future__ import annotations

import asyncio
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import AsyncMock

# Make the package importable when running as a script without a prior `pip install -e .`
sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent / "src"))

from rfid_middleware.database.models import ItemMaster
from rfid_middleware.pipeline.base import EnrichmentData, TagReadEvent
from rfid_middleware.pipeline.stages.enrichment import EnrichmentConfig, EnrichmentStage

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
N_CACHE = 10_000           # EPCs pre-loaded into the stage cache for benchmarks 1–3
N_EVENTS = 10_000          # total events processed in benchmarks 1–3
HIT_RATIO = 0.80           # fraction of events whose EPCs are in the cache
N_HIT = int(N_EVENTS * HIT_RATIO)   # 8,000 — hit events
N_MISS = N_EVENTS - N_HIT           # 2,000 — miss events

REFRESH_SIZES = [10_000, 50_000, 100_000]   # repository sizes for benchmark 4


# ---------------------------------------------------------------------------
# EPC helpers
# ---------------------------------------------------------------------------

def _epc_hit(i: int) -> str:
    """EPC guaranteed to be in the cache (indices 0..N_CACHE-1)."""
    return f"E280{i:020X}"


def _epc_miss(i: int) -> str:
    """EPC guaranteed NOT to be in the cache."""
    return f"FFFF{i:020X}"


# ---------------------------------------------------------------------------
# Stage factory and cache seeding
# ---------------------------------------------------------------------------

def _make_stage(unknown_epc_action: str = "pass") -> EnrichmentStage:
    """Create a fresh EnrichmentStage with a no-op mock repository.

    ``preload_on_start=False`` skips the initial ``_refresh_cache()`` call so
    ``start()`` is not required.  The cache is seeded directly via ``_seed_cache``.
    """
    mock_repo = AsyncMock()
    mock_repo.get_all_as_dict.return_value = {}
    return EnrichmentStage(
        config=EnrichmentConfig(
            preload_on_start=False,
            cache_refresh_interval_seconds=3600.0,
            unknown_epc_action=unknown_epc_action,  # type: ignore[arg-type]
        ),
        repository=mock_repo,
    )


def _seed_cache(stage: EnrichmentStage, n: int) -> None:
    """Directly populate ``stage._cache`` with *n* entries, bypassing the repository.

    All cache entries share the same ``EnrichmentData`` template — we want to
    measure dict lookup + attribute-assignment cost, not object-construction cost.
    """
    template = EnrichmentData(
        sku="SKU-001",
        product_name="Widget A",
        category="parts",
        description=None,
        location="warehouse-A",
        owner="team-ops",
        matched=True,
    )
    stage._cache = {_epc_hit(i): template for i in range(n)}
    stage._cache_size = n


# ---------------------------------------------------------------------------
# Event pre-generation
# ---------------------------------------------------------------------------

def _generate_events() -> tuple[list[TagReadEvent], list[TagReadEvent], list[TagReadEvent]]:
    """Return (hit_events, miss_events, all_events).

    hit_events  — N_HIT events whose EPCs are in the cache (indices 0..N_HIT-1).
    miss_events — N_MISS events whose EPCs are unknown to the cache.
    all_events  — hit_events + miss_events interleaved in declaration order
                  (first 8,000 are hits, last 2,000 are misses).

    The same event objects are reused across benchmarks.  Benchmark 1 sets
    ``event.enrichment = <EnrichmentData>``; benchmark 3 overwrites it with the
    same cached object.  The attribute-assignment cost is identical both times,
    so reuse does not distort the timings.
    """
    now = datetime(2024, 1, 1, 12, 0, tzinfo=timezone.utc)
    hit_events = [
        TagReadEvent(
            epc=_epc_hit(i),
            tid=f"E2821035{i:016X}",
            antenna_port=1,
            rssi=-55.0,
            reader_name="bench-reader-1",
            timestamp=now,
        )
        for i in range(N_HIT)
    ]
    miss_events = [
        TagReadEvent(
            epc=_epc_miss(i),
            tid=f"E2821035{i:016X}",
            antenna_port=1,
            rssi=-55.0,
            reader_name="bench-reader-1",
            timestamp=now,
        )
        for i in range(N_MISS)
    ]
    return hit_events, miss_events, hit_events + miss_events


# ---------------------------------------------------------------------------
# Benchmark 1 — Cache hit throughput
# ---------------------------------------------------------------------------

async def bench_cache_hits(hit_events: list[TagReadEvent]) -> tuple[float, int]:
    """All events resolve to a cache hit.

    Measures the hot path: ``dict.get(epc)`` → non-None → ``event.enrichment = cached``
    → append to result.  This should approach dict-lookup speed (O(1) per event).
    Returns (elapsed_seconds, passed_count).
    """
    stage = _make_stage()
    _seed_cache(stage, N_CACHE)
    start = time.perf_counter()
    result = await stage.process(hit_events)
    return time.perf_counter() - start, len(result)


# ---------------------------------------------------------------------------
# Benchmark 2 — Cache miss throughput (pass mode)
# ---------------------------------------------------------------------------

async def bench_cache_misses(miss_events: list[TagReadEvent]) -> tuple[float, int]:
    """All events are unknown EPCs; stage passes them through.

    Miss path skips the ``event.enrichment = cached`` assignment (``enrichment``
    stays ``None``).  Expected to be marginally faster than benchmark 1 because
    no ``EnrichmentData`` object is attached.
    Returns (elapsed_seconds, passed_count).
    """
    stage = _make_stage(unknown_epc_action="pass")
    _seed_cache(stage, N_CACHE)
    start = time.perf_counter()
    result = await stage.process(miss_events)
    return time.perf_counter() - start, len(result)


# ---------------------------------------------------------------------------
# Benchmark 3 — Mixed workload (80 % hit / 20 % miss, pass mode)
# ---------------------------------------------------------------------------

async def bench_mixed(all_events: list[TagReadEvent]) -> tuple[float, int, int]:
    """Process the full 10,000-event set with an 80/20 hit/miss split.

    Returns (elapsed_seconds, passed_count, enriched_count).
    ``passed_count`` equals N_EVENTS (pass mode); ``enriched_count`` equals N_HIT.
    """
    stage = _make_stage(unknown_epc_action="pass")
    _seed_cache(stage, N_CACHE)
    start = time.perf_counter()
    result = await stage.process(all_events)
    elapsed = time.perf_counter() - start
    enriched = stage.get_stats()["enriched"]
    return elapsed, len(result), enriched


# ---------------------------------------------------------------------------
# Benchmark 4 — Cache refresh time at varying repository sizes
# ---------------------------------------------------------------------------

def _make_item(epc: str) -> ItemMaster:
    """Create a transient ItemMaster instance (no DB session required).

    SQLAlchemy mapped classes are ordinary Python objects when instantiated
    outside a session — attribute access works normally.
    """
    return ItemMaster(
        epc=epc,
        sku="SKU-001",
        product_name="Widget A",
        category="parts",
        description=None,
        location="warehouse-A",
        owner="team-ops",
        metadata_={},
        is_active=True,
    )


async def bench_refresh(items: dict[str, ItemMaster]) -> float:
    """Measure the wall time of a single ``_refresh_cache()`` call.

    The repository mock returns the pre-built *items* dict instantly (no I/O).
    We measure only the dict comprehension + ``_item_to_enrichment()`` cost —
    production refresh time = these numbers + actual DB query latency.
    Returns elapsed seconds.
    """
    mock_repo = AsyncMock()
    mock_repo.get_all_as_dict.return_value = items
    stage = EnrichmentStage(
        config=EnrichmentConfig(preload_on_start=False, cache_refresh_interval_seconds=3600.0),
        repository=mock_repo,
    )
    start = time.perf_counter()
    await stage._refresh_cache()
    return time.perf_counter() - start


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _fmt(n: float) -> str:
    return f"{n:,.0f}"


def _pct(num: int, denom: int) -> str:
    return f"{100 * num / denom:.1f}%" if denom else "n/a"


def _hr() -> None:
    print("=" * 86)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

async def main() -> None:
    print("\nPre-generating test events...", flush=True)
    hit_events, miss_events, all_events = _generate_events()
    print(f"  {_fmt(N_HIT)} hit events  (EPCs present in the {_fmt(N_CACHE)}-entry cache)")
    print(f"  {_fmt(N_MISS)} miss events (EPCs absent from the cache)")
    print(f"  {_fmt(N_EVENTS)} total  ({HIT_RATIO * 100:.0f}% hit / {(1 - HIT_RATIO) * 100:.0f}% miss)")

    print(f"\nPre-generating repository mocks for benchmark 4"
          f" (up to {_fmt(max(REFRESH_SIZES))} ItemMaster instances)...", flush=True)
    refresh_item_sets: dict[int, dict[str, ItemMaster]] = {}
    for size in REFRESH_SIZES:
        refresh_item_sets[size] = {_epc_hit(i): _make_item(_epc_hit(i)) for i in range(size)}
    print(f"  Done.")

    _hr()
    print("Enrichment Stage Benchmark")
    _hr()

    # --- Run benchmarks 1–3 ---
    elapsed1, passed1 = await bench_cache_hits(hit_events)
    elapsed2, passed2 = await bench_cache_misses(miss_events)
    elapsed3, passed3, enriched3 = await bench_mixed(all_events)

    rate1 = N_HIT / elapsed1
    rate2 = N_MISS / elapsed2
    rate3 = N_EVENTS / elapsed3

    # Column widths: label, rate, pass_rate, elapsed
    C = (54, 14, 10, 10)
    SEP = "-" * sum(C)

    def header() -> str:
        return (
            f"{'Benchmark':<{C[0]}}"
            f"{'Events/sec':>{C[1]}}"
            f"{'Pass rate':>{C[2]}}"
            f"{'Elapsed':>{C[3]}}"
        )

    def row(label: str, rate: float, passed: int, n: int, elapsed: float) -> str:
        elapsed_str = f"{elapsed:.4f} s"
        return (
            f"  {label:<{C[0] - 2}}"
            f"{_fmt(rate):>{C[1]}}"
            f"{_pct(passed, n):>{C[2]}}"
            f"{elapsed_str:>{C[3]}}"
        )

    print(f"\n{header()}")
    print(SEP)
    print(row(
        f"1. Cache hits only   ({_fmt(N_HIT)} events, {_fmt(N_CACHE)}-entry cache)",
        rate1, passed1, N_HIT, elapsed1,
    ))
    print(row(
        f"2. Cache misses only ({_fmt(N_MISS)} events, pass mode)",
        rate2, passed2, N_MISS, elapsed2,
    ))
    print(row(
        f"3. Mixed workload    ({_fmt(N_HIT)}/{_fmt(N_MISS)} hit/miss, pass mode)",
        rate3, passed3, N_EVENTS, elapsed3,
    ))
    print(SEP)

    print(f"\n  Benchmark 3 breakdown:")
    print(f"    Enriched (cache hit):  {enriched3:,}  ({_pct(enriched3, N_EVENTS)})")
    not_found3 = N_EVENTS - enriched3
    print(f"    Passed  (cache miss):  {not_found3:,}  ({_pct(not_found3, N_EVENTS)})")

    # --- Benchmark 4: cache refresh at scale ---
    print(f"\nBenchmark 4 -- Cache refresh time")

    # Column widths for the refresh sub-table
    C4 = (24, 18, 18)
    SEP4 = "-" * sum(C4)
    print(f"\n  {'Repository size':<{C4[0]}}{'Refresh time':>{C4[1]}}{'Items/sec':>{C4[2]}}")
    print(f"  {SEP4}")

    for size in REFRESH_SIZES:
        elapsed = await bench_refresh(refresh_item_sets[size])
        items_per_sec = size / elapsed
        elapsed_ms_str = f"{elapsed * 1000:.1f} ms"
        print(
            f"  {f'{_fmt(size)} items':<{C4[0]}}"
            f"{elapsed_ms_str:>{C4[1]}}"
            f"{_fmt(items_per_sec):>{C4[2]}}"
        )

    print(f"  {SEP4}")

    print()
    print("Notes:")
    print("  - Hit path:  dict.get(epc) => EnrichmentData => event.enrichment = cached  (O(1))")
    print("  - Miss path: dict.get(epc) => None => event passes through unchanged       (O(1))")
    print("  - Refresh:   in-memory dict comprehension + _item_to_enrichment() per row")
    print("    I/O not included - the repository call is mocked.  Add DB query time")
    print("    for production estimates.  At 100k items, refresh should stay < 100 ms,")
    print("    well within the default 60-second interval.")
    _hr()


if __name__ == "__main__":
    asyncio.run(main())
