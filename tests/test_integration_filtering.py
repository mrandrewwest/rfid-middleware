"""Integration tests for the FilteringStage running inside the full ingest pipeline.

These tests require a running Mosquitto broker on localhost:1883.
They are excluded from the default pytest run::

    pytest -m integration

Start the Docker stack first::

    .\\scripts\\start.ps1
"""

from __future__ import annotations

import asyncio
import socket

import pytest

from rfid_middleware.config.settings import MqttSettings
from rfid_middleware.ingest.mqtt_subscriber import MqttSubscriber
from rfid_middleware.pipeline.engine import PipelineEngine
from rfid_middleware.pipeline.stages.dedup import DeduplicationStage, DedupConfig
from rfid_middleware.pipeline.stages.filtering import (
    EpcPatternRule,
    FilterConfig,
    FilteringStage,
    RssiThresholdRule,
)
from rfid_middleware.tools.simulator import TagReadSimulator, TagSimulatorConfig
from tests.conftest import CollectingStage

pytestmark = pytest.mark.integration

# ---------------------------------------------------------------------------
# Infrastructure availability check
# ---------------------------------------------------------------------------

_MOSQUITTO_HOST = "localhost"
_MOSQUITTO_PORT = 1883


def _mosquitto_reachable() -> bool:
    try:
        with socket.create_connection((_MOSQUITTO_HOST, _MOSQUITTO_PORT), timeout=2):
            return True
    except OSError:
        return False


if not _mosquitto_reachable():
    pytest.skip("Mosquitto not available at localhost:1883", allow_module_level=True)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_mqtt_settings() -> MqttSettings:
    return MqttSettings(host=_MOSQUITTO_HOST, port=_MOSQUITTO_PORT)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def collecting_stage() -> CollectingStage:
    return CollectingStage()


@pytest.fixture
async def rssi_filter_pipeline(collecting_stage: CollectingStage) -> PipelineEngine:
    """Pipeline: dedup (1 s window) → RSSI filter (min=-50) → collecting.

    A short dedup window keeps suppression low during the short test run so
    the filter has meaningful data to work with.
    """
    dedup = DeduplicationStage(DedupConfig(window_seconds=0.2))
    filt = FilteringStage(FilterConfig(rules=[RssiThresholdRule(min_rssi=-50.0)]))
    engine = PipelineEngine(stages=[dedup, filt, collecting_stage])
    await engine.start()
    yield engine
    await engine.stop()


@pytest.fixture
async def epc_filter_pipeline(
    collecting_stage: CollectingStage,
    epc_pattern: str,
) -> PipelineEngine:
    """Pipeline: EPC filter with the given pattern → collecting."""
    filt = FilteringStage(FilterConfig(rules=[EpcPatternRule(pattern=epc_pattern)]))
    engine = PipelineEngine(stages=[filt, collecting_stage])
    await engine.start()
    yield engine
    await engine.stop()


@pytest.fixture
async def rssi_subscriber(rssi_filter_pipeline: PipelineEngine) -> MqttSubscriber:
    """Live MqttSubscriber backed by the RSSI-filter pipeline."""
    sub = MqttSubscriber(settings=_make_mqtt_settings(), pipeline=rssi_filter_pipeline)
    await sub.start()
    await asyncio.sleep(0.3)  # let subscription establish
    yield sub
    await sub.stop()


@pytest.fixture
async def epc_subscriber(epc_filter_pipeline: PipelineEngine) -> MqttSubscriber:
    """Live MqttSubscriber backed by the EPC-filter pipeline."""
    sub = MqttSubscriber(settings=_make_mqtt_settings(), pipeline=epc_filter_pipeline)
    await sub.start()
    await asyncio.sleep(0.3)
    yield sub
    await sub.stop()


# ---------------------------------------------------------------------------
# Test 1: Simulator → dedup → RSSI filter → collecting
# ---------------------------------------------------------------------------


@pytest.mark.integration
async def test_rssi_filter_passes_only_strong_signals(
    rssi_subscriber: MqttSubscriber,
    collecting_stage: CollectingStage,
) -> None:
    """RSSI filter (min=-50) discards weak reads from a mixed-signal simulator.

    The simulator uses rssi_range=(-65, -25), distributing RSSI values roughly
    uniformly across that 40 dBm span.  Events with rssi < -50 (the lower 37.5%
    of the range) are filtered; events with rssi >= -50 pass.

    Assertions:
    - At least some events reach the collecting stage (the simulator did run).
    - Every event that reached collecting has rssi >= -50.
    - The collecting stage received fewer events than the simulator published
      in total (filtering removed at least some events).
    """
    sim_config = TagSimulatorConfig(
        broker_host=_MOSQUITTO_HOST,
        broker_port=_MOSQUITTO_PORT,
        reader_names=["filter-test-reader"],
        num_tags=20,
        reads_per_second=50.0,
        batch_size=1,
        rssi_range=(-65.0, -25.0),
        duration_seconds=3.0,
    )
    sim = TagReadSimulator(sim_config)

    await sim.start()
    # Wait for the simulator to finish its timed run (3 seconds) plus a buffer
    # for messages in-flight through the broker and pipeline.
    await asyncio.sleep(4.0)
    await sim.stop()

    events = collecting_stage.events
    assert len(events) > 0, "At least some events should pass through the RSSI filter"

    for event in events:
        assert event.rssi >= -50.0, (
            f"Event with rssi={event.rssi} reached collecting stage "
            "but should have been filtered by min_rssi=-50"
        )

    # The simulator published ~150 reads (50 reads/s × 3 s).  At least some
    # should have been suppressed by dedup or filtered by RSSI.
    total_published = sim._total_reads
    assert len(events) < total_published, (
        f"Expected filtering to reduce events ({len(events)} collected vs "
        f"{total_published} published); check that the filter is active"
    )


# ---------------------------------------------------------------------------
# Test 2: EPC prefix filter — matching prefix passes, non-matching drops all
# ---------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.parametrize(
    "epc_pattern,expect_some_events",
    [
        ("^E280", True),   # simulator default prefix — all reads should pass
        ("^F100", False),  # no simulator read starts with F100 — zero events
    ],
    ids=["matching-prefix", "non-matching-prefix"],
)
async def test_epc_prefix_filter_with_simulator(
    epc_pattern: str,
    expect_some_events: bool,
) -> None:
    """EPC pattern filter passes all events when the pattern matches the simulator prefix,
    and passes zero events when the pattern does not match.

    The simulator uses 'E280' as its EPC prefix, so:
    - ``^E280`` → all events pass.
    - ``^F100`` → no events pass (the entire batch is filtered).
    """
    collecting = CollectingStage()
    filt = FilteringStage(FilterConfig(rules=[EpcPatternRule(pattern=epc_pattern)]))
    engine = PipelineEngine(stages=[filt, collecting])
    await engine.start()

    sub = MqttSubscriber(settings=_make_mqtt_settings(), pipeline=engine)
    await sub.start()
    await asyncio.sleep(0.3)  # let subscription establish

    sim_config = TagSimulatorConfig(
        broker_host=_MOSQUITTO_HOST,
        broker_port=_MOSQUITTO_PORT,
        reader_names=["epc-filter-reader"],
        num_tags=20,
        reads_per_second=50.0,
        batch_size=1,
        epc_prefix="E280",
        duration_seconds=2.0,
    )
    sim = TagReadSimulator(sim_config)
    await sim.start()
    await asyncio.sleep(3.0)  # simulator runs + in-flight buffer
    await sim.stop()
    await sub.stop()
    await engine.stop()

    if expect_some_events:
        assert len(collecting.events) > 0, (
            f"Pattern '{epc_pattern}' should have passed events with E280 prefix"
        )
        for event in collecting.events:
            assert event.epc.startswith("E280"), (
                f"Event epc={event.epc!r} does not start with E280"
            )
    else:
        assert len(collecting.events) == 0, (
            f"Pattern '{epc_pattern}' should have filtered all E280 events, "
            f"but {len(collecting.events)} events passed through"
        )
