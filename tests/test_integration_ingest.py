"""Integration tests for the MQTT ingest layer.

These tests require a running Mosquitto broker on localhost:1883.
They are excluded from the default pytest run and must be requested explicitly::

    pytest -m integration

Run the full Docker stack first::

    .\\scripts\\start.ps1
"""

from __future__ import annotations

import asyncio
import json
import socket

import aiomqtt
import pytest

from rfid_middleware.config.settings import MqttSettings
from rfid_middleware.ingest.mqtt_subscriber import MqttSubscriber
from rfid_middleware.pipeline.engine import PipelineEngine
from rfid_middleware.tools.simulator import TagPopulation, TagReadSimulator, TagSimulatorConfig
from tests.conftest import CollectingStage

pytestmark = pytest.mark.integration

# ---------------------------------------------------------------------------
# Infrastructure availability check
# ---------------------------------------------------------------------------

_MOSQUITTO_HOST = "localhost"
_MOSQUITTO_PORT = 1883


def _mosquitto_reachable() -> bool:
    """Return True if Mosquitto is accepting TCP connections on localhost:1883."""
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

_VALID_PAYLOAD: dict = {
    "epc": "E2801170000002151CAE4636",
    "antennaPort": 1,
    "rssi": -52.3,
    "timestamp": "2026-02-22T14:30:00.000000Z",
    "readerName": "test-reader",
}


def _make_mqtt_settings() -> MqttSettings:
    return MqttSettings(host=_MOSQUITTO_HOST, port=_MOSQUITTO_PORT)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
async def collecting_stage() -> CollectingStage:
    """A fresh CollectingStage — inspect .events after publishing."""
    return CollectingStage()


@pytest.fixture
async def pipeline_engine(collecting_stage: CollectingStage) -> PipelineEngine:
    """A PipelineEngine backed by a single CollectingStage for assertions."""
    engine = PipelineEngine(stages=[collecting_stage])
    return engine


@pytest.fixture
async def subscriber(pipeline_engine: PipelineEngine) -> MqttSubscriber:
    """A live MqttSubscriber connected to Mosquitto with the test pipeline.

    Starts automatically on fixture setup and stops on teardown.
    A short sleep after start() gives the subscription time to establish
    before tests begin publishing.
    """
    settings = _make_mqtt_settings()
    sub = MqttSubscriber(settings=settings, pipeline=pipeline_engine)
    await sub.start()
    await asyncio.sleep(0.3)  # allow the subscription to establish
    yield sub
    await sub.stop()


@pytest.fixture
async def mqtt_client() -> aiomqtt.Client:
    """An aiomqtt publisher client connected to Mosquitto.

    Yields the connected client and disconnects on teardown.
    """
    async with aiomqtt.Client(
        hostname=_MOSQUITTO_HOST,
        port=_MOSQUITTO_PORT,
        identifier="test-publisher",
    ) as client:
        yield client


# ---------------------------------------------------------------------------
# Single read end-to-end
# ---------------------------------------------------------------------------


@pytest.mark.integration
async def test_single_read_end_to_end(
    subscriber: MqttSubscriber,
    mqtt_client: aiomqtt.Client,
    collecting_stage: CollectingStage,
) -> None:
    """One valid R700 JSON payload published to MQTT must arrive in the pipeline as a TagReadEvent.

    Verifies the complete ingest path: publish → broker → subscriber → parse → pipeline.
    """
    payload = {**_VALID_PAYLOAD, "readerName": "test-reader"}
    await mqtt_client.publish(
        "impinj/test-reader/tag_read",
        payload=json.dumps(payload),
        qos=1,
    )
    await asyncio.sleep(0.5)

    assert len(collecting_stage.events) == 1, (
        f"Expected 1 event in pipeline, got {len(collecting_stage.events)}"
    )
    event = collecting_stage.events[0]
    assert event.epc == "E2801170000002151CAE4636"
    assert event.reader_name == "test-reader"


# ---------------------------------------------------------------------------
# Multiple reads from multiple readers
# ---------------------------------------------------------------------------


@pytest.mark.integration
async def test_multiple_readers_events_routed_correctly(
    subscriber: MqttSubscriber,
    mqtt_client: aiomqtt.Client,
    collecting_stage: CollectingStage,
) -> None:
    """Events from two different readers are all received and carry the correct reader_name.

    Publishes 5 reads from reader-a and 3 from reader-b, then asserts 8 total
    events are received and correctly attributed.
    """
    payload_a = {**_VALID_PAYLOAD, "readerName": "reader-a"}
    payload_b = {**_VALID_PAYLOAD, "readerName": "reader-b", "epc": "AABBCCDDEEFF00112233AABB"}

    for _ in range(5):
        await mqtt_client.publish(
            "impinj/reader-a/tag_read",
            payload=json.dumps(payload_a),
            qos=1,
        )
    for _ in range(3):
        await mqtt_client.publish(
            "impinj/reader-b/tag_read",
            payload=json.dumps(payload_b),
            qos=1,
        )

    await asyncio.sleep(0.5)

    assert len(collecting_stage.events) == 8, (
        f"Expected 8 total events, got {len(collecting_stage.events)}"
    )
    reader_a_events = [e for e in collecting_stage.events if e.reader_name == "reader-a"]
    reader_b_events = [e for e in collecting_stage.events if e.reader_name == "reader-b"]
    assert len(reader_a_events) == 5, "Expected 5 events from reader-a"
    assert len(reader_b_events) == 3, "Expected 3 events from reader-b"


# ---------------------------------------------------------------------------
# Simulator compatibility
# ---------------------------------------------------------------------------


@pytest.mark.integration
async def test_simulator_output_parsed_by_subscriber(
    subscriber: MqttSubscriber,
    mqtt_client: aiomqtt.Client,
    collecting_stage: CollectingStage,
) -> None:
    """Payloads built by the simulator's payload factory are correctly ingested by the subscriber.

    This is the critical contract test: it proves that the simulator and the ingest
    layer agree on the JSON format, so the dev tool produces data the pipeline
    will always accept.
    """
    config = TagSimulatorConfig(
        reader_names=["sim-compat-reader"],
        num_tags=10,
        batch_size=1,
    )
    sim = TagReadSimulator(config)
    population = TagPopulation(num_tags=10, epc_prefix="E280")

    for i in range(10):
        tag = population.tags[i]
        payload = sim._build_single_payload(tag, "sim-compat-reader")
        await mqtt_client.publish(
            "impinj/sim-compat-reader/tag_read",
            payload=json.dumps(payload),
            qos=1,
        )

    await asyncio.sleep(0.8)

    assert len(collecting_stage.events) == 10, (
        f"Expected 10 events from simulator payloads, got {len(collecting_stage.events)}"
    )
    received_epcs = {e.epc for e in collecting_stage.events}
    expected_epcs = {t.epc for t in population.tags}
    assert received_epcs == expected_epcs, (
        "All simulator EPCs must be present in the pipeline events"
    )


# ---------------------------------------------------------------------------
# High-volume burst
# ---------------------------------------------------------------------------


@pytest.mark.integration
async def test_high_volume_burst_no_drops(
    subscriber: MqttSubscriber,
    mqtt_client: aiomqtt.Client,
    collecting_stage: CollectingStage,
) -> None:
    """100 messages published in rapid succession must all be delivered and processed.

    Validates that the subscriber does not drop messages under burst load and that
    QoS 1 delivery guarantees are honoured by the broker.
    """
    payload = {**_VALID_PAYLOAD, "readerName": "burst-reader"}
    for i in range(100):
        epc = f"E280{i:020X}"[:24]
        p = {**payload, "epc": epc}
        await mqtt_client.publish(
            "impinj/burst-reader/tag_read",
            payload=json.dumps(p),
            qos=1,
        )

    # Allow up to 5 seconds for all messages to arrive.
    deadline = asyncio.get_event_loop().time() + 5.0
    while len(collecting_stage.events) < 100:
        if asyncio.get_event_loop().time() >= deadline:
            break
        await asyncio.sleep(0.1)

    assert len(collecting_stage.events) == 100, (
        f"Expected 100 events under burst load, received {len(collecting_stage.events)}"
    )


# ---------------------------------------------------------------------------
# Interleaved valid and invalid messages
# ---------------------------------------------------------------------------


@pytest.mark.integration
async def test_interleaved_valid_and_invalid_messages(
    subscriber: MqttSubscriber,
    mqtt_client: aiomqtt.Client,
    collecting_stage: CollectingStage,
) -> None:
    """Invalid messages interleaved with valid ones must not corrupt the valid event count.

    Publish order: valid → invalid JSON → valid → missing-field JSON → valid.
    Expected outcome: 3 pipeline events, subscriber _error_count == 2.
    """
    valid_payload = json.dumps({**_VALID_PAYLOAD, "readerName": "interleave-reader"})
    invalid_json = b"{ this is not valid json }"
    missing_field = json.dumps({"epc": "E2801170000002151CAE4636"})  # missing required fields

    topic = "impinj/interleave-reader/tag_read"

    await mqtt_client.publish(topic, payload=valid_payload, qos=1)       # valid
    await mqtt_client.publish(topic, payload=invalid_json, qos=1)         # invalid JSON
    await mqtt_client.publish(topic, payload=valid_payload, qos=1)       # valid
    await mqtt_client.publish(topic, payload=missing_field.encode(), qos=1)  # missing fields
    await mqtt_client.publish(topic, payload=valid_payload, qos=1)       # valid

    await asyncio.sleep(0.8)

    assert len(collecting_stage.events) == 3, (
        f"Expected 3 valid events, got {len(collecting_stage.events)}"
    )
    assert subscriber._error_count == 2, (
        f"Expected 2 parse errors, got {subscriber._error_count}"
    )
