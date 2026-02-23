"""Comprehensive unit tests for FilteringStage and its rule types.

Design choices documented inline:
- Empty ``ports`` / ``readers`` lists → ValidationError at construction.
- Empty ``rules`` list with either AND or OR logic → all events pass (permissive default).
- ``TimeWindowRule`` boundaries are inclusive on both ends.
- EPC pattern matching is case-sensitive by default (Python ``re`` default).
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest
from prometheus_client import REGISTRY
from pydantic import ValidationError

from rfid_middleware.pipeline.stages.filtering import (
    AntennaPortRule,
    EpcPatternRule,
    FilterConfig,
    FilteringStage,
    ReaderNameRule,
    RssiThresholdRule,
    TimeWindowRule,
)
from tests.helpers import make_event


# ---------------------------------------------------------------------------
# Spy helper for short-circuit tests
# ---------------------------------------------------------------------------


class _SpyRule:
    """Minimal FilterRule-compatible object for short-circuit testing.

    Not a Pydantic model — injected directly into ``stage.config.rules`` after
    construction.  Pydantic v2 does not validate on assignment by default
    (``validate_assignment=False``), so no type error is raised.
    """

    def __init__(self, result: bool, name: str = "spy") -> None:
        self.name = name
        self.call_count = 0
        self._result = result

    def evaluate(self, event) -> bool:  # noqa: ANN001
        self.call_count += 1
        return self._result


# ---------------------------------------------------------------------------
# Prometheus helpers
# ---------------------------------------------------------------------------


def _prom(name: str, labels: dict | None = None) -> float:
    """Return the current value of a Prometheus metric (0.0 if unset)."""
    return REGISTRY.get_sample_value(name, labels or {}) or 0.0


# ===========================================================================
# Fixtures
# ===========================================================================


@pytest.fixture
def rssi_only_stage() -> FilteringStage:
    """FilteringStage: single RSSI threshold rule (min_rssi=-50)."""
    return FilteringStage(FilterConfig(rules=[RssiThresholdRule(min_rssi=-50.0)]))


@pytest.fixture
def epc_only_stage() -> FilteringStage:
    """FilteringStage: single EPC include pattern rule (^E280)."""
    return FilteringStage(FilterConfig(rules=[EpcPatternRule(pattern="^E280")]))


@pytest.fixture
def and_stage() -> FilteringStage:
    """FilteringStage: RSSI >= -50 AND EPC starts with E280, AND logic."""
    return FilteringStage(
        FilterConfig(
            rules=[
                RssiThresholdRule(name="rssi", min_rssi=-50.0),
                EpcPatternRule(name="epc", pattern="^E280"),
            ],
            logic="AND",
        )
    )


@pytest.fixture
def or_stage() -> FilteringStage:
    """FilteringStage: RSSI >= -50 OR EPC starts with E280, OR logic."""
    return FilteringStage(
        FilterConfig(
            rules=[
                RssiThresholdRule(name="rssi", min_rssi=-50.0),
                EpcPatternRule(name="epc", pattern="^E280"),
            ],
            logic="OR",
        )
    )


# ===========================================================================
# EPC pattern rule
# ===========================================================================


class TestEpcPatternRule:
    """Tests for EpcPatternRule — regex-based EPC filtering."""

    async def test_include_matching_epc_passes(self, epc_only_stage: FilteringStage) -> None:
        """EPC starting with E280 passes in include mode."""
        event = make_event(epc="E28011700000021519A04BC8")
        assert await epc_only_stage.process([event]) == [event]

    async def test_include_non_matching_epc_filtered(self, epc_only_stage: FilteringStage) -> None:
        """EPC not starting with E280 is filtered in include mode."""
        event = make_event(epc="F100000000000000000000AB")
        assert await epc_only_stage.process([event]) == []

    async def test_exclude_matching_epc_filtered(self) -> None:
        """EPC starting with E280 is filtered in exclude mode (logic is reversed)."""
        stage = FilteringStage(FilterConfig(rules=[EpcPatternRule(pattern="^E280", mode="exclude")]))
        assert await stage.process([make_event(epc="E28011700000021519A04BC8")]) == []

    async def test_exclude_non_matching_epc_passes(self) -> None:
        """EPC not starting with E280 passes in exclude mode."""
        stage = FilteringStage(FilterConfig(rules=[EpcPatternRule(pattern="^E280", mode="exclude")]))
        event = make_event(epc="F100000000000000000000AB")
        assert await stage.process([event]) == [event]

    async def test_suffix_pattern_matches_trailing_chars(self) -> None:
        """Pattern 'TEST$' matches EPCs whose text ends with TEST (re.search, not re.match)."""
        stage = FilteringStage(FilterConfig(rules=[EpcPatternRule(pattern="TEST$")]))
        event = make_event(epc="E280000000000000TEST")
        assert await stage.process([event]) == [event]

    async def test_wildcard_pattern_matches_all_epcs(self) -> None:
        """Pattern '.*' matches every EPC."""
        stage = FilteringStage(FilterConfig(rules=[EpcPatternRule(pattern=".*")]))
        events = [
            make_event(epc="E28011700000021519A04BC8"),
            make_event(epc="F100000000000000000000AB"),
            make_event(epc="AABBCCDDEEFF00112233AABB"),
        ]
        assert await stage.process(events) == events

    def test_invalid_regex_raises_at_construction(self) -> None:
        """An invalid regex pattern raises ValidationError at construction, not at process time."""
        with pytest.raises(ValidationError, match="Invalid regex pattern"):
            EpcPatternRule(pattern="[invalid")

    async def test_matching_is_case_sensitive_by_default(self) -> None:
        """Pattern '^e280' does NOT match EPC 'E280...' — matching is case-sensitive.

        EPCs are uppercase hex strings.  Case-sensitive matching is the correct
        default; use an inline '(?i)' flag in the pattern for case-insensitive matching.
        """
        stage = FilteringStage(FilterConfig(rules=[EpcPatternRule(pattern="^e280")]))
        event = make_event(epc="E28011700000021519A04BC8")
        assert await stage.process([event]) == [], "Lowercase pattern must not match uppercase EPC"

    async def test_inline_case_insensitive_flag_works(self) -> None:
        """Pattern '(?i)^e280' matches uppercase EPCs when the inline flag is provided."""
        stage = FilteringStage(FilterConfig(rules=[EpcPatternRule(pattern="(?i)^e280")]))
        event = make_event(epc="E28011700000021519A04BC8")
        assert await stage.process([event]) == [event]


# ===========================================================================
# RSSI threshold rule
# ===========================================================================


class TestRssiThresholdRule:
    """Tests for RssiThresholdRule — signal strength filtering."""

    async def test_min_rssi_good_event_passes(self, rssi_only_stage: FilteringStage) -> None:
        assert await rssi_only_stage.process([make_event(rssi=-42.0)]) != []

    async def test_min_rssi_weak_event_filtered(self, rssi_only_stage: FilteringStage) -> None:
        assert await rssi_only_stage.process([make_event(rssi=-65.0)]) == []

    async def test_max_rssi_moderate_event_passes(self) -> None:
        stage = FilteringStage(FilterConfig(rules=[RssiThresholdRule(max_rssi=-30.0)]))
        assert await stage.process([make_event(rssi=-42.0)]) != []

    async def test_max_rssi_strong_event_filtered(self) -> None:
        """Signal stronger than max_rssi is filtered (too close / interference)."""
        stage = FilteringStage(FilterConfig(rules=[RssiThresholdRule(max_rssi=-30.0)]))
        assert await stage.process([make_event(rssi=-25.0)]) == []

    async def test_both_bounds_event_in_range_passes(self) -> None:
        stage = FilteringStage(FilterConfig(rules=[RssiThresholdRule(min_rssi=-60.0, max_rssi=-30.0)]))
        assert await stage.process([make_event(rssi=-45.0)]) != []

    async def test_both_bounds_below_min_filtered(self) -> None:
        stage = FilteringStage(FilterConfig(rules=[RssiThresholdRule(min_rssi=-60.0, max_rssi=-30.0)]))
        assert await stage.process([make_event(rssi=-70.0)]) == []

    async def test_both_bounds_above_max_filtered(self) -> None:
        stage = FilteringStage(FilterConfig(rules=[RssiThresholdRule(min_rssi=-60.0, max_rssi=-30.0)]))
        assert await stage.process([make_event(rssi=-20.0)]) == []

    async def test_min_rssi_exact_boundary_passes(self) -> None:
        """rssi == min_rssi passes (inclusive lower boundary)."""
        stage = FilteringStage(FilterConfig(rules=[RssiThresholdRule(min_rssi=-50.0)]))
        assert await stage.process([make_event(rssi=-50.0)]) != []

    async def test_max_rssi_exact_boundary_passes(self) -> None:
        """rssi == max_rssi passes (inclusive upper boundary)."""
        stage = FilteringStage(FilterConfig(rules=[RssiThresholdRule(max_rssi=-30.0)]))
        assert await stage.process([make_event(rssi=-30.0)]) != []

    def test_neither_bound_raises_validation_error(self) -> None:
        with pytest.raises(ValidationError, match="At least one of min_rssi or max_rssi"):
            RssiThresholdRule()


# ===========================================================================
# Antenna port rule
# ===========================================================================


class TestAntennaPortRule:
    """Tests for AntennaPortRule — antenna port filtering.

    Design choice: an empty ``ports`` list raises ``ValidationError`` at construction.
    A rule with no ports is almost certainly a configuration mistake; there is no
    meaningful runtime interpretation (include-mode would filter every event,
    exclude-mode would pass every event).  Failing early is safer.
    """

    async def test_include_listed_port_passes(self) -> None:
        stage = FilteringStage(FilterConfig(rules=[AntennaPortRule(ports=[1, 2])]))
        assert await stage.process([make_event(antenna_port=1)]) != []

    async def test_include_unlisted_port_filtered(self) -> None:
        stage = FilteringStage(FilterConfig(rules=[AntennaPortRule(ports=[1, 2])]))
        assert await stage.process([make_event(antenna_port=3)]) == []

    async def test_exclude_listed_port_filtered(self) -> None:
        stage = FilteringStage(FilterConfig(rules=[AntennaPortRule(ports=[4], mode="exclude")]))
        assert await stage.process([make_event(antenna_port=4)]) == []

    async def test_exclude_unlisted_port_passes(self) -> None:
        stage = FilteringStage(FilterConfig(rules=[AntennaPortRule(ports=[4], mode="exclude")]))
        assert await stage.process([make_event(antenna_port=1)]) != []

    def test_empty_ports_raises_validation_error(self) -> None:
        """Empty ports list raises ValidationError at construction (see class docstring)."""
        with pytest.raises(ValidationError, match="ports list must not be empty"):
            AntennaPortRule(ports=[])


# ===========================================================================
# Reader name rule
# ===========================================================================


class TestReaderNameRule:
    """Tests for ReaderNameRule — reader name filtering.

    Design choice: an empty ``readers`` list raises ``ValidationError`` at construction
    for the same reason as empty ports in ``AntennaPortRule``.
    """

    async def test_include_listed_reader_passes(self) -> None:
        stage = FilteringStage(
            FilterConfig(rules=[ReaderNameRule(readers=["dock-door-1", "conveyor-east"])])
        )
        assert await stage.process([make_event(reader_name="dock-door-1")]) != []

    async def test_include_unlisted_reader_filtered(self) -> None:
        stage = FilteringStage(
            FilterConfig(rules=[ReaderNameRule(readers=["dock-door-1", "conveyor-east"])])
        )
        assert await stage.process([make_event(reader_name="shipping-dock-3")]) == []

    async def test_exclude_listed_reader_filtered(self) -> None:
        stage = FilteringStage(
            FilterConfig(rules=[ReaderNameRule(readers=["test-reader"], mode="exclude")])
        )
        assert await stage.process([make_event(reader_name="test-reader")]) == []

    async def test_exclude_unlisted_reader_passes(self) -> None:
        stage = FilteringStage(
            FilterConfig(rules=[ReaderNameRule(readers=["test-reader"], mode="exclude")])
        )
        assert await stage.process([make_event(reader_name="production-reader-1")]) != []

    def test_empty_readers_raises_validation_error(self) -> None:
        """Empty readers list raises ValidationError at construction (see class docstring)."""
        with pytest.raises(ValidationError, match="readers list must not be empty"):
            ReaderNameRule(readers=[])


# ===========================================================================
# Time window rule
# ===========================================================================


class TestTimeWindowRule:
    """Tests for TimeWindowRule — hour-of-day filtering.

    Both ``start_hour`` and ``end_hour`` are inclusive boundaries, matching
    the implementation's ``start_hour <= hour <= end_hour`` check.
    """

    async def test_normal_window_inside_passes(self) -> None:
        """10:00 UTC passes an 8–17 UTC window."""
        stage = FilteringStage(
            FilterConfig(rules=[TimeWindowRule(start_hour=8, end_hour=17, timezone="UTC")])
        )
        ts = datetime(2024, 6, 15, 10, 0, 0, tzinfo=timezone.utc)
        assert await stage.process([make_event(timestamp=ts)]) != []

    async def test_normal_window_outside_filtered(self) -> None:
        """22:00 UTC is filtered by an 8–17 UTC window."""
        stage = FilteringStage(
            FilterConfig(rules=[TimeWindowRule(start_hour=8, end_hour=17, timezone="UTC")])
        )
        ts = datetime(2024, 6, 15, 22, 0, 0, tzinfo=timezone.utc)
        assert await stage.process([make_event(timestamp=ts)]) == []

    async def test_overnight_window_after_start_passes(self) -> None:
        """23:00 passes an overnight 22–6 UTC window."""
        stage = FilteringStage(
            FilterConfig(rules=[TimeWindowRule(start_hour=22, end_hour=6, timezone="UTC")])
        )
        ts = datetime(2024, 6, 15, 23, 0, 0, tzinfo=timezone.utc)
        assert await stage.process([make_event(timestamp=ts)]) != []

    async def test_overnight_window_before_end_passes(self) -> None:
        """03:00 passes an overnight 22–6 UTC window."""
        stage = FilteringStage(
            FilterConfig(rules=[TimeWindowRule(start_hour=22, end_hour=6, timezone="UTC")])
        )
        ts = datetime(2024, 6, 15, 3, 0, 0, tzinfo=timezone.utc)
        assert await stage.process([make_event(timestamp=ts)]) != []

    async def test_overnight_window_midday_filtered(self) -> None:
        """12:00 is filtered by an overnight 22–6 UTC window."""
        stage = FilteringStage(
            FilterConfig(rules=[TimeWindowRule(start_hour=22, end_hour=6, timezone="UTC")])
        )
        ts = datetime(2024, 6, 15, 12, 0, 0, tzinfo=timezone.utc)
        assert await stage.process([make_event(timestamp=ts)]) == []

    async def test_non_utc_timezone_inside_window(self) -> None:
        """UTC timestamp correctly converted to CST before window check.

        Window 9–17 America/Chicago (CST = UTC-6 in winter).
        15:00 UTC = 09:00 CST → inside window.
        """
        stage = FilteringStage(
            FilterConfig(
                rules=[TimeWindowRule(start_hour=9, end_hour=17, timezone="America/Chicago")]
            )
        )
        ts = datetime(2024, 1, 15, 15, 0, 0, tzinfo=timezone.utc)  # 09:00 CST
        assert await stage.process([make_event(timestamp=ts)]) != []

    async def test_non_utc_timezone_outside_window(self) -> None:
        """UTC timestamp that falls outside the CST window is filtered.

        14:00 UTC = 08:00 CST → before the 9–17 CST window.
        """
        stage = FilteringStage(
            FilterConfig(
                rules=[TimeWindowRule(start_hour=9, end_hour=17, timezone="America/Chicago")]
            )
        )
        ts = datetime(2024, 1, 15, 14, 0, 0, tzinfo=timezone.utc)  # 08:00 CST
        assert await stage.process([make_event(timestamp=ts)]) == []

    async def test_start_hour_boundary_inclusive(self) -> None:
        """Event at exactly start_hour:00 passes (inclusive lower boundary)."""
        stage = FilteringStage(
            FilterConfig(rules=[TimeWindowRule(start_hour=8, end_hour=17, timezone="UTC")])
        )
        ts = datetime(2024, 6, 15, 8, 0, 0, tzinfo=timezone.utc)
        assert await stage.process([make_event(timestamp=ts)]) != []

    async def test_end_hour_boundary_inclusive(self) -> None:
        """Event at exactly end_hour:00 passes (inclusive upper boundary).

        Design choice: end_hour is inclusive, matching ``start_hour <= hour <= end_hour``
        in the implementation.  An event that arrives at 17:00 is still within a
        '8 to 17' business-hours window.
        """
        stage = FilteringStage(
            FilterConfig(rules=[TimeWindowRule(start_hour=8, end_hour=17, timezone="UTC")])
        )
        ts = datetime(2024, 6, 15, 17, 0, 0, tzinfo=timezone.utc)
        assert await stage.process([make_event(timestamp=ts)]) != []

    async def test_naive_timestamp_treated_as_utc(self) -> None:
        """A naive timestamp (no tzinfo) is treated as UTC before conversion."""
        stage = FilteringStage(
            FilterConfig(rules=[TimeWindowRule(start_hour=8, end_hour=17, timezone="UTC")])
        )
        ts = datetime(2024, 6, 15, 10, 0, 0)  # no tzinfo
        assert await stage.process([make_event(timestamp=ts)]) != []

    def test_hour_out_of_range_raises_validation_error(self) -> None:
        with pytest.raises(ValidationError):
            TimeWindowRule(start_hour=24, end_hour=17)
        with pytest.raises(ValidationError):
            TimeWindowRule(start_hour=8, end_hour=-1)


# ===========================================================================
# AND logic — combined rules
# ===========================================================================


class TestAndLogic:
    """FilteringStage with multiple rules in AND mode (all must pass)."""

    async def test_both_pass(self, and_stage: FilteringStage) -> None:
        event = make_event(rssi=-42.0, epc="E28011700000021519A04BC8")
        assert await and_stage.process([event]) == [event]

    async def test_rssi_ok_epc_bad_filtered(self, and_stage: FilteringStage) -> None:
        assert await and_stage.process([make_event(rssi=-42.0, epc="F100000000000000000000AB")]) == []

    async def test_rssi_bad_epc_ok_filtered(self, and_stage: FilteringStage) -> None:
        assert await and_stage.process([make_event(rssi=-65.0, epc="E28011700000021519A04BC8")]) == []

    async def test_both_fail_filtered(self, and_stage: FilteringStage) -> None:
        assert await and_stage.process([make_event(rssi=-65.0, epc="F100000000000000000000AB")]) == []

    async def test_three_rules_all_must_pass(self) -> None:
        """Three AND-mode rules: all must be satisfied."""
        stage = FilteringStage(
            FilterConfig(
                rules=[
                    RssiThresholdRule(name="rssi", min_rssi=-50.0),
                    EpcPatternRule(name="epc", pattern="^E280"),
                    AntennaPortRule(name="port", ports=[1, 2]),
                ],
                logic="AND",
            )
        )
        # All pass
        good = make_event(rssi=-42.0, epc="E28011700000021519A04BC8", antenna_port=1)
        assert await stage.process([good]) == [good]

        # Port fails — even though RSSI and EPC are fine
        bad_port = make_event(rssi=-42.0, epc="E28011700000021519A04BC8", antenna_port=3)
        assert await stage.process([bad_port]) == []


# ===========================================================================
# OR logic — combined rules
# ===========================================================================


class TestOrLogic:
    """FilteringStage with multiple rules in OR mode (any must pass)."""

    async def test_both_pass(self, or_stage: FilteringStage) -> None:
        event = make_event(rssi=-42.0, epc="E28011700000021519A04BC8")
        assert await or_stage.process([event]) == [event]

    async def test_only_rssi_satisfied_passes(self, or_stage: FilteringStage) -> None:
        event = make_event(rssi=-42.0, epc="F100000000000000000000AB")
        assert await or_stage.process([event]) == [event]

    async def test_only_epc_satisfied_passes(self, or_stage: FilteringStage) -> None:
        event = make_event(rssi=-65.0, epc="E28011700000021519A04BC8")
        assert await or_stage.process([event]) == [event]

    async def test_neither_satisfied_filtered(self, or_stage: FilteringStage) -> None:
        assert await or_stage.process([make_event(rssi=-65.0, epc="F100000000000000000000AB")]) == []


# ===========================================================================
# Short-circuit evaluation
# ===========================================================================


class TestShortCircuit:
    """Tests that AND/OR evaluation short-circuits as expected.

    Uses ``_SpyRule`` instances injected directly into ``stage.config.rules``
    after construction.  Pydantic v2 does not validate on direct attribute
    assignment by default (``validate_assignment=False``).
    """

    async def test_and_short_circuits_after_first_false(self) -> None:
        """AND mode: rules 2 and 3 are skipped when rule 1 returns False."""
        spy1 = _SpyRule(result=False, name="rule_1")
        spy2 = _SpyRule(result=True, name="rule_2")
        spy3 = _SpyRule(result=True, name="rule_3")

        stage = FilteringStage(FilterConfig(logic="AND"))
        stage.config.rules = [spy1, spy2, spy3]  # type: ignore[assignment]

        result = await stage.process([make_event()])

        assert result == []
        assert spy1.call_count == 1, "Rule 1 must be evaluated"
        assert spy2.call_count == 0, "Rule 2 must be skipped (AND short-circuit)"
        assert spy3.call_count == 0, "Rule 3 must be skipped (AND short-circuit)"

    async def test_or_short_circuits_after_first_true(self) -> None:
        """OR mode: rules 2 and 3 are skipped when rule 1 returns True."""
        spy1 = _SpyRule(result=True, name="rule_1")
        spy2 = _SpyRule(result=False, name="rule_2")
        spy3 = _SpyRule(result=False, name="rule_3")

        stage = FilteringStage(FilterConfig(logic="OR"))
        stage.config.rules = [spy1, spy2, spy3]  # type: ignore[assignment]

        result = await stage.process([make_event()])

        assert len(result) == 1
        assert spy1.call_count == 1, "Rule 1 must be evaluated"
        assert spy2.call_count == 0, "Rule 2 must be skipped (OR short-circuit)"
        assert spy3.call_count == 0, "Rule 3 must be skipped (OR short-circuit)"

    async def test_and_evaluates_all_when_all_pass(self) -> None:
        """AND mode: every rule is evaluated when all return True."""
        spies = [_SpyRule(result=True, name=f"rule_{i}") for i in range(3)]
        stage = FilteringStage(FilterConfig(logic="AND"))
        stage.config.rules = spies  # type: ignore[assignment]

        result = await stage.process([make_event()])

        assert len(result) == 1
        for i, spy in enumerate(spies):
            assert spy.call_count == 1, f"Rule {i} must be evaluated exactly once"

    async def test_or_evaluates_all_when_all_fail(self) -> None:
        """OR mode: every rule is evaluated when all return False."""
        spies = [_SpyRule(result=False, name=f"rule_{i}") for i in range(3)]
        stage = FilteringStage(FilterConfig(logic="OR"))
        stage.config.rules = spies  # type: ignore[assignment]

        result = await stage.process([make_event()])

        assert result == []
        for i, spy in enumerate(spies):
            assert spy.call_count == 1, f"Rule {i} must be evaluated exactly once"


# ===========================================================================
# Enabled / disabled
# ===========================================================================


class TestEnabledDisabled:
    """Tests for the FilterConfig.enabled flag."""

    async def test_disabled_stage_passes_all_events(self) -> None:
        """With enabled=False, all events pass regardless of rules."""
        stage = FilteringStage(
            FilterConfig(
                rules=[RssiThresholdRule(min_rssi=0.0)],  # Would filter every event
                enabled=False,
            )
        )
        events = [make_event(rssi=-90.0) for _ in range(10)]
        assert await stage.process(events) == events

    async def test_enabled_stage_applies_rules(self) -> None:
        """With enabled=True (default), rules are applied normally."""
        stage = FilteringStage(FilterConfig(rules=[RssiThresholdRule(min_rssi=0.0)]))
        events = [make_event(rssi=-90.0) for _ in range(10)]
        assert await stage.process(events) == []


# ===========================================================================
# Stats and Prometheus metrics
# ===========================================================================


class TestStatsAndMetrics:
    """Tests for get_stats() return values and Prometheus counter increments."""

    async def test_stats_sums_correctly(self) -> None:
        """received == passed + filtered after a mixed batch."""
        stage = FilteringStage(FilterConfig(rules=[RssiThresholdRule(min_rssi=-50.0)]))
        events = [
            make_event(rssi=-42.0),  # passes
            make_event(rssi=-65.0),  # filtered
            make_event(rssi=-48.0),  # passes
            make_event(rssi=-80.0),  # filtered
            make_event(rssi=-30.0),  # passes
        ]
        await stage.process(events)

        stats = stage.get_stats()
        assert stats["received"] == 5
        assert stats["passed"] == 3
        assert stats["filtered"] == 2
        assert stats["received"] == stats["passed"] + stats["filtered"]

    async def test_filtered_by_rule_counts_per_rule(self) -> None:
        """filtered_by_rule counts rejections under the correct rule name."""
        stage = FilteringStage(
            FilterConfig(
                rules=[
                    RssiThresholdRule(name="my_rssi", min_rssi=-50.0),
                    EpcPatternRule(name="my_epc", pattern="^E280"),
                ],
                logic="AND",
            )
        )
        # RSSI fails → rejected by my_rssi
        await stage.process([make_event(rssi=-65.0, epc="E28011700000021519A04BC8")])
        # EPC fails → rejected by my_epc (RSSI passes first, AND continues to EPC)
        await stage.process([make_event(rssi=-42.0, epc="F100000000000000000000AB")])
        # Both fail → first rule (RSSI) is blamed (AND short-circuits)
        await stage.process([make_event(rssi=-65.0, epc="F100000000000000000000AB")])

        stats = stage.get_stats()
        assert stats["filtered_by_rule"].get("my_rssi", 0) == 2
        assert stats["filtered_by_rule"].get("my_epc", 0) == 1

    async def test_or_no_match_label_used_when_all_or_rules_fail(self) -> None:
        """OR mode: events failing all rules are tracked under '_or_no_match'."""
        stage = FilteringStage(
            FilterConfig(
                rules=[RssiThresholdRule(name="rssi", min_rssi=-50.0)],
                logic="OR",
            )
        )
        await stage.process([make_event(rssi=-65.0)])

        stats = stage.get_stats()
        assert stats["filtered_by_rule"].get("_or_no_match", 0) == 1

    async def test_prometheus_counters_increment(self) -> None:
        """filter_reads_received_total, _passed_total, and _filtered_total all increment."""
        rule_name = "prom_test_rssi"
        stage = FilteringStage(
            FilterConfig(rules=[RssiThresholdRule(name=rule_name, min_rssi=-50.0)])
        )

        before_recv = _prom("filter_reads_received_total")
        before_pass = _prom("filter_reads_passed_total")
        before_filt = _prom("filter_reads_filtered_total", {"rule_name": rule_name})

        events = [
            make_event(rssi=-42.0),  # passes
            make_event(rssi=-65.0),  # filtered
            make_event(rssi=-30.0),  # passes
        ]
        await stage.process(events)

        assert _prom("filter_reads_received_total") - before_recv == 3
        assert _prom("filter_reads_passed_total") - before_pass == 2
        assert _prom("filter_reads_filtered_total", {"rule_name": rule_name}) - before_filt == 1


# ===========================================================================
# Edge cases
# ===========================================================================


class TestEdgeCases:
    """Edge cases for FilteringStage."""

    async def test_empty_rules_and_logic_passes_all(self) -> None:
        """Empty rules + AND logic passes every event (vacuously true).

        Design choice: no constraints → no filtering.  Consistent with SQL
        semantics where an empty WHERE clause matches all rows.
        """
        stage = FilteringStage(FilterConfig(rules=[], logic="AND"))
        events = [make_event() for _ in range(5)]
        assert await stage.process(events) == events

    async def test_empty_rules_or_logic_passes_all(self) -> None:
        """Empty rules + OR logic also passes every event.

        Design choice: both AND and OR treat an empty rule set as 'pass through'.
        This provides a predictable default when no rules are configured — silently
        dropping all events when OR has no clauses would be a surprising footgun.
        """
        stage = FilteringStage(FilterConfig(rules=[], logic="OR"))
        events = [make_event() for _ in range(5)]
        assert await stage.process(events) == events

    async def test_single_rule_and_or_produce_same_result(self) -> None:
        """With one rule, AND and OR produce identical outcomes."""
        rule = RssiThresholdRule(min_rssi=-50.0)
        and_stage = FilteringStage(FilterConfig(rules=[rule], logic="AND"))
        or_stage = FilteringStage(FilterConfig(rules=[rule], logic="OR"))

        good = make_event(rssi=-42.0)
        bad = make_event(rssi=-65.0)

        assert await and_stage.process([good, bad]) == [good]
        assert await or_stage.process([good, bad]) == [good]

    async def test_empty_batch_returns_empty_list(self) -> None:
        stage = FilteringStage(FilterConfig(rules=[RssiThresholdRule(min_rssi=-50.0)]))
        assert await stage.process([]) == []

    async def test_all_events_pass_full_list_returned(self) -> None:
        stage = FilteringStage(FilterConfig(rules=[RssiThresholdRule(min_rssi=-100.0)]))
        events = [make_event(rssi=-50.0 + i) for i in range(5)]
        assert await stage.process(events) == events

    async def test_all_events_filtered_empty_returned(self) -> None:
        stage = FilteringStage(FilterConfig(rules=[RssiThresholdRule(min_rssi=0.0)]))
        events = [make_event(rssi=-50.0) for _ in range(5)]
        assert await stage.process(events) == []
