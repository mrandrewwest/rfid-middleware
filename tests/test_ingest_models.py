"""Tests for Impinj R700 MQTT payload parsing models."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from rfid_middleware.ingest.models import ImpinjTagReadBatch, ImpinjTagReadPayload
from rfid_middleware.pipeline.base import TagReadEvent

# ---------------------------------------------------------------------------
# Shared fixtures
# ---------------------------------------------------------------------------

VALID_PAYLOAD: dict = {
    "epc": "E2801170000002151CAE4636",
    "tid": "E2801170200072181CAE4636",
    "antennaPort": 1,
    "rssi": -52.3,
    "phaseAngle": 74.5,
    "frequency": 902.75,
    "timestamp": "2024-06-01T12:00:00.000Z",
    "readerName": "dock-reader-01",
    "gpiStates": [{"port": 1, "state": False}],
}


# ---------------------------------------------------------------------------
# ImpinjTagReadPayload — happy-path parsing
# ---------------------------------------------------------------------------


def test_parse_valid_single_read() -> None:
    payload = ImpinjTagReadPayload.model_validate(VALID_PAYLOAD)

    assert payload.epc == "E2801170000002151CAE4636"
    assert payload.tid == "E2801170200072181CAE4636"
    assert payload.antenna_port == 1
    assert payload.rssi == pytest.approx(-52.3)
    assert payload.phase_angle == pytest.approx(74.5)
    assert payload.frequency == pytest.approx(902.75)
    assert payload.reader_name == "dock-reader-01"
    assert payload.gpi_states == [{"port": 1, "state": False}]
    assert isinstance(payload.timestamp, datetime)


def test_optional_fields_default_to_none() -> None:
    """Omitting all optional fields leaves them as None."""
    minimal = {
        "epc": "E2801170000002151CAE4636",
        "antennaPort": 2,
        "rssi": -45.0,
        "timestamp": "2024-06-01T12:00:00Z",
        "readerName": "dock-reader-02",
    }
    payload = ImpinjTagReadPayload.model_validate(minimal)

    assert payload.tid is None
    assert payload.phase_angle is None
    assert payload.frequency is None
    assert payload.gpi_states is None


def test_tid_is_preserved_when_present() -> None:
    """A non-null tid value is round-tripped unchanged."""
    tid = "E2821035AABBCCDD11223344"
    payload = ImpinjTagReadPayload.model_validate({**VALID_PAYLOAD, "tid": tid})

    assert payload.tid == tid


def test_gpi_states_roundtrip() -> None:
    """A non-empty gpiStates list of dicts is preserved exactly."""
    gpi = [{"port": 1, "state": True}, {"port": 2, "state": False}]
    payload = ImpinjTagReadPayload.model_validate({**VALID_PAYLOAD, "gpiStates": gpi})

    assert payload.gpi_states == gpi, "gpiStates must roundtrip without modification"


def test_snake_case_field_names_accepted() -> None:
    """populate_by_name=True means Python names also work."""
    payload = ImpinjTagReadPayload.model_validate(
        {
            "epc": "A1B2C3D4E5F6A1B2C3D4E5F6",
            "antenna_port": 3,
            "rssi": -38.0,
            "timestamp": "2024-06-01T09:00:00Z",
            "reader_name": "dock-reader-03",
        }
    )
    assert payload.antenna_port == 3
    assert payload.reader_name == "dock-reader-03"


# ---------------------------------------------------------------------------
# EPC validation
# ---------------------------------------------------------------------------


def test_epc_is_uppercased() -> None:
    """Lowercase hex EPC is uppercased on ingest."""
    payload = ImpinjTagReadPayload.model_validate(
        {**VALID_PAYLOAD, "epc": "e28011700000021519a04bc8"}
    )
    assert payload.epc == "E28011700000021519A04BC8"


def test_epc_whitespace_stripped_and_uppercased() -> None:
    payload = ImpinjTagReadPayload.model_validate(
        {**VALID_PAYLOAD, "epc": "  e2801170000002151cae4636  "}
    )
    assert payload.epc == "E2801170000002151CAE4636"


def test_epc_rejects_non_hex_characters() -> None:
    with pytest.raises(ValidationError, match="non-hex"):
        ImpinjTagReadPayload.model_validate({**VALID_PAYLOAD, "epc": "ZZZZZZZZZZZZZZZZZZZZZZZZ"})


def test_epc_rejects_empty_string() -> None:
    with pytest.raises(ValidationError):
        ImpinjTagReadPayload.model_validate({**VALID_PAYLOAD, "epc": "   "})


def test_epc_rejects_non_string() -> None:
    with pytest.raises(ValidationError):
        ImpinjTagReadPayload.model_validate({**VALID_PAYLOAD, "epc": 12345})


# ---------------------------------------------------------------------------
# Timestamp parsing
# ---------------------------------------------------------------------------


def test_timestamp_iso8601_z_suffix() -> None:
    """ISO 8601 string with Z suffix is parsed to a tz-aware UTC datetime."""
    ts = "2026-02-22T14:30:00.123456Z"
    payload = ImpinjTagReadPayload.model_validate({**VALID_PAYLOAD, "timestamp": ts})

    assert isinstance(payload.timestamp, datetime)
    assert payload.timestamp == datetime(2026, 2, 22, 14, 30, 0, 123456, tzinfo=timezone.utc)


def test_timestamp_iso8601_utc_offset() -> None:
    """ISO 8601 string with explicit +00:00 offset is parsed to a tz-aware UTC datetime."""
    ts = "2026-02-22T14:30:00+00:00"
    payload = ImpinjTagReadPayload.model_validate({**VALID_PAYLOAD, "timestamp": ts})

    assert isinstance(payload.timestamp, datetime)
    assert payload.timestamp.year == 2026
    assert payload.timestamp.month == 2
    assert payload.timestamp.day == 22
    assert payload.timestamp.hour == 14
    assert payload.timestamp.minute == 30
    assert payload.timestamp.second == 0


# ---------------------------------------------------------------------------
# RSSI validation
# ---------------------------------------------------------------------------


def test_rssi_normal_value() -> None:
    """A mid-range RSSI value like -42.5 dBm is accepted and preserved."""
    payload = ImpinjTagReadPayload.model_validate({**VALID_PAYLOAD, "rssi": -42.5})
    assert payload.rssi == pytest.approx(-42.5)


def test_rssi_at_lower_boundary() -> None:
    """RSSI of exactly -100.0 dBm (lowest valid value) is accepted."""
    payload = ImpinjTagReadPayload.model_validate({**VALID_PAYLOAD, "rssi": -100.0})
    assert payload.rssi == pytest.approx(-100.0)


def test_rssi_at_upper_boundary() -> None:
    """RSSI of exactly 0.0 dBm (highest valid value) is accepted."""
    payload = ImpinjTagReadPayload.model_validate({**VALID_PAYLOAD, "rssi": 0.0})
    assert payload.rssi == pytest.approx(0.0)


def test_rssi_below_range_rejected() -> None:
    """RSSI of -101.0 dBm (below the -100 floor) raises ValidationError."""
    with pytest.raises(ValidationError):
        ImpinjTagReadPayload.model_validate({**VALID_PAYLOAD, "rssi": -101.0})


def test_rssi_above_range_rejected() -> None:
    """RSSI of 1.0 dBm (above the 0 ceiling) raises ValidationError."""
    with pytest.raises(ValidationError):
        ImpinjTagReadPayload.model_validate({**VALID_PAYLOAD, "rssi": 1.0})


# ---------------------------------------------------------------------------
# antenna_port validation
# ---------------------------------------------------------------------------


def test_antenna_port_1_passes() -> None:
    """Port 1 is the minimum valid antenna port and must be accepted."""
    payload = ImpinjTagReadPayload.model_validate({**VALID_PAYLOAD, "antennaPort": 1})
    assert payload.antenna_port == 1


def test_antenna_port_zero_rejected() -> None:
    """Port 0 is below the minimum valid port (ge=1) and must raise ValidationError."""
    with pytest.raises(ValidationError):
        ImpinjTagReadPayload.model_validate({**VALID_PAYLOAD, "antennaPort": 0})


def test_antenna_port_negative_rejected() -> None:
    """Port -1 is negative and must raise ValidationError."""
    with pytest.raises(ValidationError):
        ImpinjTagReadPayload.model_validate({**VALID_PAYLOAD, "antennaPort": -1})


# ---------------------------------------------------------------------------
# Missing required fields
# ---------------------------------------------------------------------------


def test_missing_epc_raises() -> None:
    bad = {k: v for k, v in VALID_PAYLOAD.items() if k != "epc"}
    with pytest.raises(ValidationError):
        ImpinjTagReadPayload.model_validate(bad)


def test_missing_antenna_port_raises() -> None:
    bad = {k: v for k, v in VALID_PAYLOAD.items() if k != "antennaPort"}
    with pytest.raises(ValidationError):
        ImpinjTagReadPayload.model_validate(bad)


def test_missing_rssi_raises() -> None:
    bad = {k: v for k, v in VALID_PAYLOAD.items() if k != "rssi"}
    with pytest.raises(ValidationError):
        ImpinjTagReadPayload.model_validate(bad)


def test_missing_timestamp_raises() -> None:
    bad = {k: v for k, v in VALID_PAYLOAD.items() if k != "timestamp"}
    with pytest.raises(ValidationError):
        ImpinjTagReadPayload.model_validate(bad)


def test_missing_reader_name_raises() -> None:
    bad = {k: v for k, v in VALID_PAYLOAD.items() if k != "readerName"}
    with pytest.raises(ValidationError):
        ImpinjTagReadPayload.model_validate(bad)


# ---------------------------------------------------------------------------
# ImpinjTagReadBatch
# ---------------------------------------------------------------------------


def test_parse_explicit_batch() -> None:
    data = {"reads": [VALID_PAYLOAD, {**VALID_PAYLOAD, "epc": "A1B2C3D4E5F6A1B2C3D4E5F6"}]}
    batch = ImpinjTagReadBatch.model_validate(data)

    assert len(batch.reads) == 2
    assert batch.reads[0].epc == "E2801170000002151CAE4636"
    assert batch.reads[1].epc == "A1B2C3D4E5F6A1B2C3D4E5F6"


def test_parse_list_of_reads() -> None:
    data = [VALID_PAYLOAD, {**VALID_PAYLOAD, "rssi": -30.0}]
    batch = ImpinjTagReadBatch.model_validate(data)

    assert len(batch.reads) == 2
    assert batch.reads[1].rssi == pytest.approx(-30.0)


def test_single_dict_auto_wrapped_to_batch() -> None:
    """A single tag read dict (no 'reads' key) is wrapped into a one-element batch."""
    batch = ImpinjTagReadBatch.model_validate(VALID_PAYLOAD)

    assert len(batch.reads) == 1
    assert batch.reads[0].epc == "E2801170000002151CAE4636"


def test_single_dict_with_reads_key_not_double_wrapped() -> None:
    """A dict that already has a 'reads' key is treated as a batch, not wrapped."""
    data = {"reads": [VALID_PAYLOAD]}
    batch = ImpinjTagReadBatch.model_validate(data)

    assert len(batch.reads) == 1


def test_empty_list_batch_raises() -> None:
    """An empty list is not a valid batch — at least one read is required."""
    with pytest.raises(ValidationError, match="at least 1"):
        ImpinjTagReadBatch.model_validate([])


# ---------------------------------------------------------------------------
# to_tag_read_event()
# ---------------------------------------------------------------------------


def test_to_tag_read_event_field_mapping() -> None:
    payload = ImpinjTagReadPayload.model_validate(VALID_PAYLOAD)
    event = payload.to_tag_read_event()

    assert isinstance(event, TagReadEvent)
    assert event.epc == "E2801170000002151CAE4636"
    assert event.tid == "E2801170200072181CAE4636"
    assert event.antenna_port == 1
    assert event.rssi == pytest.approx(-52.3)
    assert event.phase_angle == pytest.approx(74.5)
    assert event.frequency == pytest.approx(902.75)
    assert event.reader_name == "dock-reader-01"
    assert event.timestamp == payload.timestamp


def test_to_tag_read_event_with_optional_nones() -> None:
    minimal = {
        "epc": "E2801170000002151CAE4636",
        "antennaPort": 4,
        "rssi": -60.0,
        "timestamp": "2024-06-01T08:30:00Z",
        "readerName": "staging-reader-01",
    }
    event = ImpinjTagReadPayload.model_validate(minimal).to_tag_read_event()

    assert event.tid is None
    assert event.phase_angle is None
    assert event.frequency is None


def test_to_tag_read_event_timestamp_preserved() -> None:
    ts = "2024-06-01T15:45:30.123456Z"
    payload = ImpinjTagReadPayload.model_validate({**VALID_PAYLOAD, "timestamp": ts})
    event = payload.to_tag_read_event()

    assert event.timestamp == datetime(2024, 6, 1, 15, 45, 30, 123456, tzinfo=timezone.utc)
