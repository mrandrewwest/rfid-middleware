"""Tests for the RFID tag read simulator."""

from __future__ import annotations

import json

import pytest

from rfid_middleware.ingest.models import ImpinjTagReadPayload
from rfid_middleware.tools.simulator import (
    SimTag,
    TagPopulation,
    TagReadSimulator,
    TagSimulatorConfig,
    _FCC_FREQUENCIES,
)


# ---------------------------------------------------------------------------
# TagPopulation
# ---------------------------------------------------------------------------


class TestTagPopulation:
    def test_unique_epcs(self) -> None:
        """All generated EPCs must be distinct."""
        pop = TagPopulation(num_tags=100, epc_prefix="E280")
        epcs = [t.epc for t in pop.tags]
        assert len(epcs) == len(set(epcs))

    def test_unique_tids(self) -> None:
        """All generated TIDs must be distinct."""
        pop = TagPopulation(num_tags=100, epc_prefix="E280")
        tids = [t.tid for t in pop.tags]
        assert len(tids) == len(set(tids))

    def test_epc_length(self) -> None:
        """Each EPC must be exactly 24 characters."""
        pop = TagPopulation(num_tags=100, epc_prefix="E280")
        for tag in pop.tags:
            assert len(tag.epc) == 24, f"Bad EPC length: {tag.epc!r}"

    def test_epc_valid_hex(self) -> None:
        """Each EPC must be a valid uppercase hex string."""
        pop = TagPopulation(num_tags=100, epc_prefix="E280")
        for tag in pop.tags:
            # int() raises ValueError if the string is not valid hex.
            int(tag.epc, 16)
            assert tag.epc == tag.epc.upper()

    def test_epc_prefix(self) -> None:
        """All EPCs must start with the configured prefix."""
        pop = TagPopulation(num_tags=100, epc_prefix="E280")
        for tag in pop.tags:
            assert tag.epc.startswith("E280")

    def test_tid_length(self) -> None:
        """Each TID must be exactly 24 characters."""
        pop = TagPopulation(num_tags=100, epc_prefix="E280")
        for tag in pop.tags:
            assert len(tag.tid) == 24, f"Bad TID length: {tag.tid!r}"

    def test_tid_prefix(self) -> None:
        """All TIDs must begin with the Monza R6-P MDID+model prefix."""
        pop = TagPopulation(num_tags=100, epc_prefix="E280")
        for tag in pop.tags:
            assert tag.tid.startswith("E2821035"), f"Bad TID prefix: {tag.tid!r}"

    def test_population_size(self) -> None:
        """The population must contain exactly num_tags entries."""
        pop = TagPopulation(num_tags=37, epc_prefix="E280")
        assert len(pop.tags) == 37

    def test_random_tag_always_in_population(self) -> None:
        """random_tag() must always return a member of the population."""
        pop = TagPopulation(num_tags=50, epc_prefix="E280")
        tag_set = set(pop.tags)
        for _ in range(1000):
            assert pop.random_tag() in tag_set

    def test_random_tags_count(self) -> None:
        """random_tags(n) must return exactly n tags."""
        pop = TagPopulation(num_tags=50, epc_prefix="E280")
        result = pop.random_tags(10)
        assert len(result) == 10

    def test_random_tags_all_in_population(self) -> None:
        """Every tag returned by random_tags() must be in the population."""
        pop = TagPopulation(num_tags=50, epc_prefix="E280")
        tag_set = set(pop.tags)
        for tag in pop.random_tags(200):
            assert tag in tag_set

    def test_random_tags_with_replacement(self) -> None:
        """With a single-tag population, random_tags(n) must return n copies of it."""
        pop = TagPopulation(num_tags=1, epc_prefix="E280")
        result = pop.random_tags(5)
        assert len(result) == 5
        assert all(t == pop.tags[0] for t in result)

    def test_custom_prefix(self) -> None:
        """TagPopulation respects a non-default EPC prefix."""
        pop = TagPopulation(num_tags=20, epc_prefix="ABCD")
        for tag in pop.tags:
            assert tag.epc.startswith("ABCD")
            assert len(tag.epc) == 24


# ---------------------------------------------------------------------------
# FCC frequency list
# ---------------------------------------------------------------------------


class TestFccFrequencies:
    def test_lower_bound(self) -> None:
        """Frequency list must start at 902.75 MHz."""
        assert _FCC_FREQUENCIES[0] == pytest.approx(902.75)

    def test_upper_bound(self) -> None:
        """Frequency list must end at 927.25 MHz."""
        assert _FCC_FREQUENCIES[-1] == pytest.approx(927.25)

    def test_step_size(self) -> None:
        """Consecutive frequencies must be exactly 0.5 MHz apart."""
        for a, b in zip(_FCC_FREQUENCIES, _FCC_FREQUENCIES[1:]):
            assert b - a == pytest.approx(0.5, abs=0.001)

    def test_count(self) -> None:
        """The FCC band at 0.5 MHz steps yields 50 channels."""
        assert len(_FCC_FREQUENCIES) == 50

    def test_all_in_fcc_band(self) -> None:
        """Every frequency must fall within the FCC UHF RFID band."""
        for f in _FCC_FREQUENCIES:
            assert 902.0 <= f <= 928.0


# ---------------------------------------------------------------------------
# Payload format
# ---------------------------------------------------------------------------


class TestPayloadFormat:
    def test_payload_parses_as_ingest_model(self) -> None:
        """A simulator payload must be accepted by ImpinjTagReadPayload.

        This proves the simulator produces data that the ingest layer can consume
        without modification.
        """
        config = TagSimulatorConfig(reader_names=["test-reader"], num_tags=10)
        sim = TagReadSimulator(config)
        pop = TagPopulation(10, "E280")
        tag = pop.random_tag()

        payload = sim._build_single_payload(tag, "test-reader")
        parsed = ImpinjTagReadPayload.model_validate(payload)

        assert parsed.epc == tag.epc
        assert parsed.tid == tag.tid
        assert parsed.reader_name == "test-reader"
        assert parsed.antenna_port in config.antenna_ports
        assert config.rssi_range[0] <= parsed.rssi <= config.rssi_range[1]
        assert parsed.frequency in _FCC_FREQUENCIES

    def test_payload_fields_present(self) -> None:
        """Every expected R700 field must appear in the payload dict."""
        config = TagSimulatorConfig(reader_names=["r1"], num_tags=5)
        sim = TagReadSimulator(config)
        pop = TagPopulation(5, "E280")
        tag = pop.random_tag()

        payload = sim._build_single_payload(tag, "r1")

        expected_keys = {
            "epc", "tid", "antennaPort", "rssi",
            "phaseAngle", "frequency", "timestamp", "readerName", "gpiStates",
        }
        assert set(payload.keys()) == expected_keys

    def test_payload_json_round_trips(self) -> None:
        """The payload must survive a JSON serialise/deserialise round-trip."""
        config = TagSimulatorConfig(reader_names=["r1"], num_tags=5)
        sim = TagReadSimulator(config)
        pop = TagPopulation(5, "E280")
        tag = pop.random_tag()

        payload = sim._build_single_payload(tag, "r1")
        assert json.loads(json.dumps(payload)) == payload

    def test_payload_timestamp_format(self) -> None:
        """Timestamp must match ISO 8601 with microseconds and Z suffix."""
        import re

        config = TagSimulatorConfig(reader_names=["r1"], num_tags=5)
        sim = TagReadSimulator(config)
        pop = TagPopulation(5, "E280")
        tag = pop.random_tag()

        payload = sim._build_single_payload(tag, "r1")
        ts = payload["timestamp"]
        pattern = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z$"
        assert re.match(pattern, ts), f"Unexpected timestamp format: {ts!r}"

    def test_gpi_states_empty_list(self) -> None:
        """gpiStates must be an empty list."""
        config = TagSimulatorConfig(reader_names=["r1"], num_tags=5)
        sim = TagReadSimulator(config)
        pop = TagPopulation(5, "E280")
        tag = pop.random_tag()
        payload = sim._build_single_payload(tag, "r1")
        assert payload["gpiStates"] == []

    def test_rssi_within_configured_range(self) -> None:
        """RSSI must stay within the configured rssi_range for many samples."""
        config = TagSimulatorConfig(
            reader_names=["r1"],
            num_tags=5,
            rssi_range=(-80.0, -30.0),
        )
        sim = TagReadSimulator(config)
        pop = TagPopulation(5, "E280")
        tag = pop.random_tag()

        for _ in range(500):
            payload = sim._build_single_payload(tag, "r1")
            assert -80.0 <= payload["rssi"] <= -30.0

    def test_antenna_port_within_configured_ports(self) -> None:
        """antennaPort must always be one of the configured antenna_ports."""
        config = TagSimulatorConfig(
            reader_names=["r1"],
            num_tags=5,
            antenna_ports=[2, 4],
        )
        sim = TagReadSimulator(config)
        pop = TagPopulation(5, "E280")
        tag = pop.random_tag()

        seen = set()
        for _ in range(200):
            payload = sim._build_single_payload(tag, "r1")
            assert payload["antennaPort"] in (2, 4)
            seen.add(payload["antennaPort"])
        # Both ports should appear after 200 draws.
        assert seen == {2, 4}


# ---------------------------------------------------------------------------
# Rate calculation
# ---------------------------------------------------------------------------


class TestRateCalculation:
    def test_delay_two_readers_100rps(self) -> None:
        """2 readers × batch_size 1 at 100 rps → 0.02 s delay per cycle."""
        config = TagSimulatorConfig(
            reader_names=["r1", "r2"],
            reads_per_second=100.0,
            batch_size=1,
        )
        reads_per_cycle = len(config.reader_names) * config.batch_size  # 2
        delay = reads_per_cycle / config.reads_per_second  # 0.02 s
        assert delay == pytest.approx(0.02)

    def test_reads_per_reader_per_second(self) -> None:
        """With 2 readers at 100 rps, each reader sees ~50 reads/sec."""
        config = TagSimulatorConfig(
            reader_names=["r1", "r2"],
            reads_per_second=100.0,
            batch_size=1,
        )
        reads_per_cycle = len(config.reader_names) * config.batch_size
        delay = reads_per_cycle / config.reads_per_second
        # Cycles per second × reads per reader per cycle.
        per_reader_rate = config.batch_size / delay
        assert per_reader_rate == pytest.approx(50.0)

    def test_delay_with_batch_size(self) -> None:
        """2 readers × batch_size 5 at 100 rps → 0.10 s delay per cycle."""
        config = TagSimulatorConfig(
            reader_names=["r1", "r2"],
            reads_per_second=100.0,
            batch_size=5,
        )
        reads_per_cycle = len(config.reader_names) * config.batch_size  # 10
        delay = reads_per_cycle / config.reads_per_second  # 0.10 s
        assert delay == pytest.approx(0.10)

    def test_single_reader_delay(self) -> None:
        """1 reader at 200 rps → 0.005 s delay per cycle."""
        config = TagSimulatorConfig(
            reader_names=["r1"],
            reads_per_second=200.0,
            batch_size=1,
        )
        reads_per_cycle = len(config.reader_names) * config.batch_size
        delay = reads_per_cycle / config.reads_per_second
        assert delay == pytest.approx(0.005)


# ---------------------------------------------------------------------------
# Config defaults
# ---------------------------------------------------------------------------


class TestTagSimulatorConfig:
    def test_defaults(self) -> None:
        cfg = TagSimulatorConfig()
        assert cfg.broker_host == "localhost"
        assert cfg.broker_port == 1883
        assert cfg.reader_names == ["sim-reader-01", "sim-reader-02"]
        assert cfg.num_tags == 50
        assert cfg.reads_per_second == 100.0
        assert cfg.batch_size == 1
        assert cfg.antenna_ports == [1, 2, 3, 4]
        assert cfg.rssi_range == (-65.0, -25.0)
        assert cfg.duration_seconds is None
        assert cfg.epc_prefix == "E280"
