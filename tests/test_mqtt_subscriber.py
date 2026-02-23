"""Unit tests for MqttSubscriber._handle_message."""

from __future__ import annotations

import json
from dataclasses import dataclass
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from rfid_middleware.config.settings import MqttSettings
from rfid_middleware.ingest.mqtt_subscriber import MqttSubscriber
from rfid_middleware.pipeline.base import TagReadEvent
from rfid_middleware.pipeline.engine import PipelineEngine

# ---------------------------------------------------------------------------
# Fake MQTT message helpers
# ---------------------------------------------------------------------------


@dataclass
class _Topic:
    _value: str

    def __str__(self) -> str:
        return self._value


@dataclass
class _Message:
    topic: _Topic
    payload: bytes


def _msg(topic: str, body: dict | list | str | bytes) -> _Message:
    """Build a fake aiomqtt Message."""
    if isinstance(body, (dict, list)):
        payload = json.dumps(body).encode()
    elif isinstance(body, str):
        payload = body.encode()
    else:
        payload = body
    return _Message(topic=_Topic(topic), payload=payload)


# ---------------------------------------------------------------------------
# Realistic payloads
# ---------------------------------------------------------------------------

VALID_PAYLOAD: dict = {
    "epc": "E2801170000002151CAE4636",
    "antennaPort": 1,
    "rssi": -52.3,
    "timestamp": "2024-06-01T12:00:00Z",
    "readerName": "dock-reader-01",
}

VALID_TOPIC = "impinj/dock-reader-01/tag_read"


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def mock_pipeline() -> MagicMock:
    pipeline = MagicMock(spec=PipelineEngine)
    pipeline.process = AsyncMock(return_value=[])
    return pipeline


@pytest.fixture
def subscriber(mock_pipeline: MagicMock) -> MqttSubscriber:
    settings = MqttSettings()
    return MqttSubscriber(settings=settings, pipeline=mock_pipeline)


# ---------------------------------------------------------------------------
# Happy-path: single read
# ---------------------------------------------------------------------------


async def test_handle_valid_single_read_calls_pipeline(
    subscriber: MqttSubscriber, mock_pipeline: MagicMock
) -> None:
    await subscriber._handle_message(_msg(VALID_TOPIC, VALID_PAYLOAD))

    mock_pipeline.process.assert_awaited_once()
    events: list[TagReadEvent] = mock_pipeline.process.call_args[0][0]
    assert len(events) == 1
    assert events[0].epc == "E2801170000002151CAE4636"
    assert events[0].reader_name == "dock-reader-01"
    assert events[0].antenna_port == 1
    assert events[0].rssi == pytest.approx(-52.3)


async def test_handle_valid_single_read_increments_message_count(
    subscriber: MqttSubscriber, mock_pipeline: MagicMock
) -> None:
    assert subscriber._message_count == 0
    await subscriber._handle_message(_msg(VALID_TOPIC, VALID_PAYLOAD))
    assert subscriber._message_count == 1
    assert subscriber._error_count == 0


# ---------------------------------------------------------------------------
# Batch payload
# ---------------------------------------------------------------------------


async def test_handle_batch_payload_calls_pipeline_once_with_all_events(
    subscriber: MqttSubscriber, mock_pipeline: MagicMock
) -> None:
    batch = [
        VALID_PAYLOAD,
        {**VALID_PAYLOAD, "epc": "A1B2C3D4E5F6A1B2C3D4E5F6"},
        {**VALID_PAYLOAD, "epc": "DEADBEEFDEADBEEFDEADBEEF"},
    ]
    await subscriber._handle_message(_msg(VALID_TOPIC, batch))

    mock_pipeline.process.assert_awaited_once()
    events: list[TagReadEvent] = mock_pipeline.process.call_args[0][0]
    assert len(events) == 3
    assert events[0].epc == "E2801170000002151CAE4636"
    assert events[1].epc == "A1B2C3D4E5F6A1B2C3D4E5F6"
    assert events[2].epc == "DEADBEEFDEADBEEFDEADBEEF"
    assert subscriber._message_count == 1


# ---------------------------------------------------------------------------
# Malformed JSON
# ---------------------------------------------------------------------------


async def test_handle_malformed_json_increments_error_count(
    subscriber: MqttSubscriber, mock_pipeline: MagicMock
) -> None:
    await subscriber._handle_message(_msg(VALID_TOPIC, "not json {{{"))

    mock_pipeline.process.assert_not_awaited()
    assert subscriber._error_count == 1
    assert subscriber._message_count == 0


async def test_handle_malformed_json_does_not_raise(
    subscriber: MqttSubscriber,
) -> None:
    """Invalid UTF-8 bytes are caught gracefully — no exception propagates."""
    # Should silently handle without propagating
    await subscriber._handle_message(_msg(VALID_TOPIC, b"\xff\xfe invalid utf-8"))
    assert subscriber._error_count == 1


async def test_handle_empty_payload_caught_gracefully(
    subscriber: MqttSubscriber, mock_pipeline: MagicMock
) -> None:
    """An empty payload (b'') triggers a JSONDecodeError that is caught, not propagated."""
    await subscriber._handle_message(_msg(VALID_TOPIC, b""))

    mock_pipeline.process.assert_not_awaited()
    assert subscriber._error_count == 1
    assert subscriber._message_count == 0


# ---------------------------------------------------------------------------
# Schema validation failures
# ---------------------------------------------------------------------------


async def test_handle_valid_json_invalid_payload_increments_error_count(
    subscriber: MqttSubscriber, mock_pipeline: MagicMock
) -> None:
    """Valid JSON whose epc field is not a string raises ValidationError, counted as an error."""
    await subscriber._handle_message(_msg(VALID_TOPIC, {"epc": 12345}))

    mock_pipeline.process.assert_not_awaited()
    assert subscriber._error_count == 1
    assert subscriber._message_count == 0


async def test_handle_missing_required_fields_increments_error_count(
    subscriber: MqttSubscriber, mock_pipeline: MagicMock
) -> None:
    """A payload missing antennaPort, rssi, timestamp, readerName raises ValidationError."""
    # Missing antennaPort, rssi, timestamp, readerName
    await subscriber._handle_message(_msg(VALID_TOPIC, {"epc": "E2801170000002151CAE4636"}))

    mock_pipeline.process.assert_not_awaited()
    assert subscriber._error_count == 1
    assert subscriber._message_count == 0


async def test_handle_invalid_epc_increments_error_count(
    subscriber: MqttSubscriber, mock_pipeline: MagicMock
) -> None:
    await subscriber._handle_message(
        _msg(VALID_TOPIC, {**VALID_PAYLOAD, "epc": "NOT-HEX-VALUE"})
    )

    mock_pipeline.process.assert_not_awaited()
    assert subscriber._error_count == 1


async def test_handle_rssi_out_of_range_increments_error_count(
    subscriber: MqttSubscriber, mock_pipeline: MagicMock
) -> None:
    await subscriber._handle_message(
        _msg(VALID_TOPIC, {**VALID_PAYLOAD, "rssi": 10.0})
    )

    mock_pipeline.process.assert_not_awaited()
    assert subscriber._error_count == 1


# ---------------------------------------------------------------------------
# Unexpected topic format
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad_topic",
    [
        "some/other/topic",
        "impinj/reader/wrong_suffix",
        "impinj/reader",
        "too/many/slash/parts",
        "",
    ],
)
async def test_handle_unexpected_topic_skips_processing(
    subscriber: MqttSubscriber, mock_pipeline: MagicMock, bad_topic: str
) -> None:
    await subscriber._handle_message(_msg(bad_topic, VALID_PAYLOAD))

    mock_pipeline.process.assert_not_awaited()
    # Unexpected topic is not a parse error — just silently skipped
    assert subscriber._error_count == 0
    assert subscriber._message_count == 0


# ---------------------------------------------------------------------------
# Reader name extraction from topic
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "topic,expected_reader",
    [
        ("impinj/dock-door-1/tag_read", "dock-door-1"),
        ("impinj/conveyor-reader/tag_read", "conveyor-reader"),
        ("impinj/staging-area-02/tag_read", "staging-area-02"),
    ],
)
async def test_reader_name_extracted_correctly(
    mock_pipeline: MagicMock, topic: str, expected_reader: str
) -> None:
    settings = MqttSettings()
    subscriber = MqttSubscriber(settings=settings, pipeline=mock_pipeline)
    payload = {**VALID_PAYLOAD, "readerName": expected_reader}

    await subscriber._handle_message(_msg(topic, payload))

    events: list[TagReadEvent] = mock_pipeline.process.call_args[0][0]
    assert events[0].reader_name == expected_reader
    assert subscriber._message_count == 1
    assert subscriber._error_count == 0


# ---------------------------------------------------------------------------
# Prometheus metrics updated correctly
# ---------------------------------------------------------------------------


async def test_prometheus_metrics_incremented_on_success(
    subscriber: MqttSubscriber, mock_pipeline: MagicMock
) -> None:
    with (
        patch("rfid_middleware.ingest.mqtt_subscriber.m") as mock_m,
    ):
        mock_m.mqtt_messages_received_total = MagicMock()
        mock_m.tag_reads_ingested_total = MagicMock()
        mock_m.mqtt_parse_errors_total = MagicMock()

        await subscriber._handle_message(_msg(VALID_TOPIC, VALID_PAYLOAD))

        mock_m.mqtt_messages_received_total.labels.assert_called_once_with(
            reader_name="dock-reader-01"
        )
        mock_m.mqtt_messages_received_total.labels.return_value.inc.assert_called_once()
        mock_m.tag_reads_ingested_total.labels.assert_called_once_with(
            reader_name="dock-reader-01"
        )
        mock_m.tag_reads_ingested_total.labels.return_value.inc.assert_called_once_with(1)
        mock_m.mqtt_parse_errors_total.inc.assert_not_called()


async def test_prometheus_parse_error_incremented_on_bad_json(
    subscriber: MqttSubscriber,
) -> None:
    with patch("rfid_middleware.ingest.mqtt_subscriber.m") as mock_m:
        mock_m.mqtt_parse_errors_total = MagicMock()
        mock_m.mqtt_messages_received_total = MagicMock()
        mock_m.tag_reads_ingested_total = MagicMock()

        await subscriber._handle_message(_msg(VALID_TOPIC, "bad json"))

        mock_m.mqtt_parse_errors_total.inc.assert_called_once()
        mock_m.mqtt_messages_received_total.labels.assert_not_called()


# ---------------------------------------------------------------------------
# is_connected initial state
# ---------------------------------------------------------------------------


def test_is_connected_defaults_to_false(subscriber: MqttSubscriber) -> None:
    assert subscriber.is_connected is False


# ---------------------------------------------------------------------------
# Message count accumulates across multiple messages
# ---------------------------------------------------------------------------


async def test_message_count_accumulates(
    subscriber: MqttSubscriber, mock_pipeline: MagicMock
) -> None:
    """_message_count increments once per successfully processed message."""
    for _ in range(5):
        await subscriber._handle_message(_msg(VALID_TOPIC, VALID_PAYLOAD))

    assert subscriber._message_count == 5
    assert subscriber._error_count == 0
    assert mock_pipeline.process.await_count == 5


async def test_mixed_valid_and_invalid_messages_track_separately(
    subscriber: MqttSubscriber, mock_pipeline: MagicMock
) -> None:
    """After 2 valid + 1 invalid messages, _message_count == 2 and _error_count == 1."""
    await subscriber._handle_message(_msg(VALID_TOPIC, VALID_PAYLOAD))
    await subscriber._handle_message(_msg(VALID_TOPIC, "not json"))
    await subscriber._handle_message(_msg(VALID_TOPIC, VALID_PAYLOAD))

    assert subscriber._message_count == 2, "Only successfully processed messages count"
    assert subscriber._error_count == 1, "Only parse/validation failures count as errors"


# ---------------------------------------------------------------------------
# Pipeline processing error handling
# ---------------------------------------------------------------------------


async def test_pipeline_error_increments_error_count(
    subscriber: MqttSubscriber, mock_pipeline: MagicMock
) -> None:
    """When pipeline.process raises, the error is caught and _error_count increments."""
    mock_pipeline.process.side_effect = RuntimeError("downstream failure")

    await subscriber._handle_message(_msg(VALID_TOPIC, VALID_PAYLOAD))

    assert subscriber._error_count == 1
    assert subscriber._message_count == 0


async def test_pipeline_error_does_not_crash_subscriber(
    subscriber: MqttSubscriber, mock_pipeline: MagicMock
) -> None:
    """A pipeline exception on one message must not prevent subsequent messages from processing."""
    mock_pipeline.process.side_effect = [RuntimeError("first fails"), None]

    await subscriber._handle_message(_msg(VALID_TOPIC, VALID_PAYLOAD))  # raises
    mock_pipeline.process.side_effect = None  # reset — next call succeeds
    mock_pipeline.process.return_value = []
    await subscriber._handle_message(_msg(VALID_TOPIC, VALID_PAYLOAD))  # succeeds

    assert subscriber._error_count == 1, "Only the first (failing) call is counted as an error"
    assert subscriber._message_count == 1, "The second (succeeding) call increments message_count"
