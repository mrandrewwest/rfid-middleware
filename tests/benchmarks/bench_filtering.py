"""Benchmark for FilteringStage — validates throughput and quantifies rule-type costs.

Run with:
    python -m tests.benchmarks.bench_filtering
"""

from __future__ import annotations

import asyncio
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

# Make the package importable when running as a script without a prior `pip install -e .`
sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent / "src"))

from rfid_middleware.pipeline.base import TagReadEvent
from rfid_middleware.pipeline.stages.filtering import (
    AntennaPortRule,
    EpcPatternRule,
    FilterConfig,
    FilteringStage,
    ReaderNameRule,
    RssiThresholdRule,
)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
N_EVENTS = 10_000
READER_POOL = [
    "reader-dock-1",
    "reader-dock-2",
    "reader-dock-3",
    "reader-gate-A",
    "reader-gate-B",
]
ANTENNA_PORTS = [1, 2, 3, 4]
RSSI_MIN, RSSI_MAX = -80.0, -20.0  # uniform distribution range (60-unit spread)
SEED = 42

# RSSI thresholds and expected pass rates (RSSI uniform in [-80, -20]):
#   min_rssi=-75 → passes [-75, -20] = 55/60 ≈ 91.7%  (lenient)
#   min_rssi=-50 → passes [-50, -20] = 30/60 = 50.0%  (moderate)
#   min_rssi=-26 → passes [-26, -20] =  6/60 ≈ 10.0%  (strict)
RSSI_LENIENT: float = -75.0    # Benchmark 3: nearly all events reach subsequent rules
RSSI_MODERATE: float = -50.0   # Benchmark 1: single-rule baseline
RSSI_STRICT: float = -26.0     # Benchmark 4: ~90% rejected at rule 1

EPC_PATTERN = "^E280"                                                       # exactly 50% match
ANTENNA_WHITELIST = [1, 2]                                                  # ~50% pass (2/4 ports)
READER_WHITELIST = ["reader-dock-1", "reader-dock-2", "reader-dock-3"]     # 60% pass (3/5 names)


# ---------------------------------------------------------------------------
# Event generation
# ---------------------------------------------------------------------------

def _generate_events(n: int, seed: int = SEED) -> list[TagReadEvent]:
    """Pre-generate n TagReadEvents with varied EPC prefixes, RSSI, ports, and readers.

    EPC prefix alternates: even indices → E280..., odd → F100... (exactly 50% each).
    RSSI is uniformly distributed in [RSSI_MIN, RSSI_MAX].
    Antenna port and reader name are independently and uniformly random.
    """
    rng = random.Random(seed)
    now = datetime(2024, 1, 1, 12, 0, tzinfo=timezone.utc)
    events: list[TagReadEvent] = []
    for i in range(n):
        prefix = "E280" if i % 2 == 0 else "F100"
        events.append(
            TagReadEvent(
                epc=f"{prefix}{i:020X}",
                tid=f"E2821035{i:016X}",
                antenna_port=rng.choice(ANTENNA_PORTS),
                rssi=rng.uniform(RSSI_MIN, RSSI_MAX),
                reader_name=rng.choice(READER_POOL),
                timestamp=now,
            )
        )
    return events


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _fmt(n: float) -> str:
    return f"{n:,.0f}"


def _pct(num: int, denom: int) -> str:
    return f"{100 * num / denom:.1f}%" if denom else "n/a"


def _hr() -> None:
    print("=" * 86)


async def _run_stage(config: FilterConfig, events: list[TagReadEvent]) -> tuple[float, int]:
    """Instantiate a fresh FilteringStage, process all events, return (elapsed_s, passed_count)."""
    stage = FilteringStage(config)
    start = time.perf_counter()
    result = await stage.process(events)
    return time.perf_counter() - start, len(result)


# ---------------------------------------------------------------------------
# Benchmark 1 — Single RSSI rule
# ---------------------------------------------------------------------------

async def bench_single_rssi(events: list[TagReadEvent]) -> tuple[float, int]:
    """Single numeric threshold: min_rssi=-50, expected ~50% pass rate.

    Establishes the baseline cost of a cheap comparison rule with no regex overhead.
    """
    return await _run_stage(
        FilterConfig(rules=[RssiThresholdRule(min_rssi=RSSI_MODERATE)]),
        events,
    )


# ---------------------------------------------------------------------------
# Benchmark 2 — Single EPC regex rule
# ---------------------------------------------------------------------------

async def bench_single_epc(events: list[TagReadEvent]) -> tuple[float, int]:
    """Single compiled regex: ^E280, expected exactly 50% pass rate.

    Regex matching on 24-char hex strings is inherently more expensive than a
    float comparison. This benchmark quantifies that overhead at the same pass rate.
    """
    return await _run_stage(
        FilterConfig(rules=[EpcPatternRule(pattern=EPC_PATTERN)]),
        events,
    )


# ---------------------------------------------------------------------------
# Benchmark 3 — Multi-rule AND, lenient first rule (worst-case evaluation cost)
# ---------------------------------------------------------------------------

async def bench_multi_rule_and(events: list[TagReadEvent]) -> tuple[float, int]:
    """4-rule AND with a lenient first rule (RSSI>=-75, passes ~91.7%).

    Near-worst-case: almost all events reach rule 2 (regex), rule 3 (set lookup),
    and rule 4 (set lookup). Quantifies the cumulative cost of evaluating all rules.

    Expected cascade:
        Rule 1 RSSI>=-75:    ~91.7% pass  → ~8,167 events reach rule 2
        Rule 2 EPC ^E280:    ~50.0% pass  → ~4,083 events reach rule 3
        Rule 3 antenna [1,2]:~50.0% pass  → ~2,042 events reach rule 4
        Rule 4 readers ×3/5: ~60.0% pass  → ~1,225 events pass overall (~12.3%)
    """
    return await _run_stage(
        FilterConfig(
            rules=[
                RssiThresholdRule(name="rssi", min_rssi=RSSI_LENIENT),
                EpcPatternRule(name="epc", pattern=EPC_PATTERN),
                AntennaPortRule(name="antenna", ports=ANTENNA_WHITELIST),
                ReaderNameRule(name="reader", readers=READER_WHITELIST),
            ],
            logic="AND",
        ),
        events,
    )


# ---------------------------------------------------------------------------
# Benchmark 4 — Multi-rule AND, strict first rule (short-circuit effectiveness)
# ---------------------------------------------------------------------------

async def bench_short_circuit(events: list[TagReadEvent]) -> tuple[float, int]:
    """Same 4-rule AND config, but the first rule rejects ~90% of events (RSSI>=-26).

    Short-circuit: ~90% of events are rejected at rule 1 and skip the more expensive
    EPC regex (rule 2) entirely. Only ~10% of events proceed to rules 2–4.

    Comparing throughput here vs Benchmark 3 isolates the value of rule ordering.
    """
    return await _run_stage(
        FilterConfig(
            rules=[
                RssiThresholdRule(name="rssi", min_rssi=RSSI_STRICT),
                EpcPatternRule(name="epc", pattern=EPC_PATTERN),
                AntennaPortRule(name="antenna", ports=ANTENNA_WHITELIST),
                ReaderNameRule(name="reader", readers=READER_WHITELIST),
            ],
            logic="AND",
        ),
        events,
    )


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

async def main() -> None:
    print("\nPre-generating test events...", flush=True)
    events = _generate_events(N_EVENTS)

    e280_count = sum(1 for e in events if e.epc.startswith("E280"))
    rssi_values = [e.rssi for e in events]
    above_50 = sum(1 for r in rssi_values if r >= RSSI_MODERATE)
    above_26 = sum(1 for r in rssi_values if r >= RSSI_STRICT)

    print(f"  {_fmt(N_EVENTS)} events ready.")
    print(f"  EPC:   {e280_count:,} × E280 prefix ({_pct(e280_count, N_EVENTS)}), "
          f"{N_EVENTS - e280_count:,} × F100 prefix ({_pct(N_EVENTS - e280_count, N_EVENTS)})")
    print(f"  RSSI:  range [{min(rssi_values):.1f}, {max(rssi_values):.1f}] dBm, "
          f"avg {sum(rssi_values)/len(rssi_values):.1f} dBm")
    print(f"         {above_50:,} events >= {RSSI_MODERATE:.0f} dBm ({_pct(above_50, N_EVENTS)})  "
          f"| {above_26:,} events >= {RSSI_STRICT:.0f} dBm ({_pct(above_26, N_EVENTS)})")

    _hr()
    print("Filtering Stage Benchmark")
    _hr()

    elapsed1, passed1 = await bench_single_rssi(events)
    elapsed2, passed2 = await bench_single_epc(events)
    elapsed3, passed3 = await bench_multi_rule_and(events)
    elapsed4, passed4 = await bench_short_circuit(events)

    rate1 = N_EVENTS / elapsed1
    rate2 = N_EVENTS / elapsed2
    rate3 = N_EVENTS / elapsed3
    rate4 = N_EVENTS / elapsed4

    # Column widths: label=52, rate=14, pass_rate=10, elapsed=10
    C = (52, 14, 10, 10)
    SEP = "-" * sum(C)

    def header() -> str:
        return (
            f"{'Benchmark':<{C[0]}}"
            f"{'Events/sec':>{C[1]}}"
            f"{'Pass rate':>{C[2]}}"
            f"{'Elapsed':>{C[3]}}"
        )

    def row(label: str, rate: float, passed: int, elapsed: float) -> str:
        elapsed_str = f"{elapsed:.4f} s"
        return (
            f"  {label:<{C[0] - 2}}"
            f"{_fmt(rate):>{C[1]}}"
            f"{_pct(passed, N_EVENTS):>{C[2]}}"
            f"{elapsed_str:>{C[3]}}"
        )

    print(f"\n{header()}")
    print(SEP)
    print(row(f"1. Single RSSI rule  (min_rssi={RSSI_MODERATE:.0f})", rate1, passed1, elapsed1))
    print(row(f"2. Single EPC regex  ({EPC_PATTERN})", rate2, passed2, elapsed2))
    print(row(f"3. Multi-rule AND    (lenient 1st rule, RSSI>={RSSI_LENIENT:.0f})", rate3, passed3, elapsed3))
    print(row(f"4. Multi-rule AND    (strict 1st rule,  RSSI>={RSSI_STRICT:.0f})", rate4, passed4, elapsed4))
    print(SEP)

    regex_overhead = rate1 / rate2 if rate2 else 0.0
    short_circuit_gain = rate4 / rate3 if rate3 else 0.0
    # Fraction of rule 2-4 evaluations avoided by strict first rule vs lenient
    lenient_r2_evals = passed1 / N_EVENTS  # fraction of events that proceed past rule 1 in b3
    strict_r2_evals = passed4 / N_EVENTS   # approximate fraction that proceed in b4 (post rule-1)
    # More precisely: fraction reaching rule 2 = fraction passing rule 1
    lenient_reach_r2 = above_50 / N_EVENTS   # ~50% for lenient (b3 uses RSSI_MODERATE... wait)

    # Actually B3 uses RSSI_LENIENT (-75), B4 uses RSSI_STRICT (-26)
    above_75 = sum(1 for r in rssi_values if r >= RSSI_LENIENT)
    lenient_reach_r2_pct = 100 * above_75 / N_EVENTS
    strict_reach_r2_pct = 100 * above_26 / N_EVENTS

    print(f"\nAnalysis:")
    print(f"  Regex vs numeric overhead:  {regex_overhead:.2f}x  "
          f"(benchmark 2 is {1/regex_overhead:.2f}x the speed of benchmark 1)")
    print(f"  Short-circuit speedup:      {short_circuit_gain:.2f}x  "
          f"(benchmark 4 vs benchmark 3)")
    print(f"  Events reaching rule 2:")
    print(f"    Benchmark 3 (lenient):    ~{lenient_reach_r2_pct:.1f}%  of events evaluate the EPC regex")
    print(f"    Benchmark 4 (strict):     ~{strict_reach_r2_pct:.1f}%  of events evaluate the EPC regex")

    print()
    print("Tip: In AND mode, place your most selective rule first.")
    print("     When the first rule rejects most events, subsequent rules (including")
    print("     expensive EPC regex matches) are skipped via short-circuit evaluation.")
    print("     Ideal order: cheap + selective first, expensive + permissive last.")
    _hr()


if __name__ == "__main__":
    asyncio.run(main())
