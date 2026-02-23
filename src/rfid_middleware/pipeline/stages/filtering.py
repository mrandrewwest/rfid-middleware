"""Filtering pipeline stage — evaluates tag read events against configurable filter rules."""

from __future__ import annotations

import re
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Annotated, Any, Literal, Union
from zoneinfo import ZoneInfo

import structlog
from pydantic import BaseModel, Discriminator, PrivateAttr, Tag, field_validator, model_validator

from rfid_middleware.observability.metrics import (
    filter_reads_filtered_total,
    filter_reads_passed_total,
    filter_reads_received_total,
)
from rfid_middleware.pipeline.base import PipelineStage, TagReadEvent


# ---------------------------------------------------------------------------
# Rule models
# ---------------------------------------------------------------------------


class EpcPatternRule(BaseModel):
    """Filter by EPC regex pattern."""

    type: Literal["epc_pattern"] = "epc_pattern"
    name: str = "epc_pattern"
    pattern: str
    mode: Literal["include", "exclude"] = "include"

    _compiled: re.Pattern = PrivateAttr()

    @field_validator("pattern")
    @classmethod
    def _validate_pattern(cls, v: str) -> str:
        try:
            re.compile(v)
        except re.error as e:
            raise ValueError(f"Invalid regex pattern '{v}': {e}") from e
        return v

    def model_post_init(self, __context: Any) -> None:
        self._compiled = re.compile(self.pattern)

    def evaluate(self, event: TagReadEvent) -> bool:
        matched = bool(self._compiled.search(event.epc))
        return matched if self.mode == "include" else not matched


class RssiThresholdRule(BaseModel):
    """Filter by RSSI signal strength bounds."""

    type: Literal["rssi_threshold"] = "rssi_threshold"
    name: str = "rssi_threshold"
    min_rssi: float | None = None
    max_rssi: float | None = None

    @model_validator(mode="after")
    def _require_at_least_one(self) -> RssiThresholdRule:
        if self.min_rssi is None and self.max_rssi is None:
            raise ValueError("At least one of min_rssi or max_rssi must be set")
        return self

    def evaluate(self, event: TagReadEvent) -> bool:
        if self.min_rssi is not None and event.rssi < self.min_rssi:
            return False
        if self.max_rssi is not None and event.rssi > self.max_rssi:
            return False
        return True


class AntennaPortRule(BaseModel):
    """Filter by antenna port number."""

    type: Literal["antenna_port"] = "antenna_port"
    name: str = "antenna_port"
    ports: list[int]
    mode: Literal["include", "exclude"] = "include"

    _ports_set: frozenset[int] = PrivateAttr()

    @field_validator("ports")
    @classmethod
    def _require_non_empty_ports(cls, v: list[int]) -> list[int]:
        if not v:
            raise ValueError("ports list must not be empty")
        return v

    def model_post_init(self, __context: Any) -> None:
        self._ports_set = frozenset(self.ports)

    def evaluate(self, event: TagReadEvent) -> bool:
        in_set = event.antenna_port in self._ports_set
        return in_set if self.mode == "include" else not in_set


class ReaderNameRule(BaseModel):
    """Filter by reader name."""

    type: Literal["reader_name"] = "reader_name"
    name: str = "reader_name"
    readers: list[str]
    mode: Literal["include", "exclude"] = "include"

    _readers_set: frozenset[str] = PrivateAttr()

    @field_validator("readers")
    @classmethod
    def _require_non_empty_readers(cls, v: list[str]) -> list[str]:
        if not v:
            raise ValueError("readers list must not be empty")
        return v

    def model_post_init(self, __context: Any) -> None:
        self._readers_set = frozenset(self.readers)

    def evaluate(self, event: TagReadEvent) -> bool:
        in_set = event.reader_name in self._readers_set
        return in_set if self.mode == "include" else not in_set


class TimeWindowRule(BaseModel):
    """Filter by time-of-day window in a configurable timezone.

    Supports overnight windows where start_hour > end_hour
    (e.g., start_hour=22, end_hour=6 means 10 PM to 6 AM).
    Both start_hour and end_hour are inclusive.
    """

    type: Literal["time_window"] = "time_window"
    name: str = "time_window"
    start_hour: int  # 0–23
    end_hour: int    # 0–23
    timezone: str = "UTC"

    _tz: ZoneInfo = PrivateAttr()

    @field_validator("start_hour", "end_hour")
    @classmethod
    def _validate_hour(cls, v: int) -> int:
        if not 0 <= v <= 23:
            raise ValueError(f"Hour must be in range 0–23, got {v}")
        return v

    def model_post_init(self, __context: Any) -> None:
        self._tz = ZoneInfo(self.timezone)

    def evaluate(self, event: TagReadEvent) -> bool:
        ts = event.timestamp
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        local_ts = ts.astimezone(self._tz)
        hour = local_ts.hour

        if self.start_hour <= self.end_hour:
            # Normal window, e.g., 8 to 18
            return self.start_hour <= hour <= self.end_hour
        else:
            # Overnight window, e.g., 22 to 6
            return hour >= self.start_hour or hour <= self.end_hour


# ---------------------------------------------------------------------------
# Discriminated union for rule config parsing
# ---------------------------------------------------------------------------

FilterRule = Annotated[
    Union[
        Annotated[EpcPatternRule, Tag("epc_pattern")],
        Annotated[RssiThresholdRule, Tag("rssi_threshold")],
        Annotated[AntennaPortRule, Tag("antenna_port")],
        Annotated[ReaderNameRule, Tag("reader_name")],
        Annotated[TimeWindowRule, Tag("time_window")],
    ],
    Discriminator("type"),
]


# ---------------------------------------------------------------------------
# Stage config and stats
# ---------------------------------------------------------------------------


class FilterConfig(BaseModel):
    """Configuration for the filtering stage."""

    rules: list[FilterRule] = []
    logic: Literal["AND", "OR"] = "AND"
    enabled: bool = True


@dataclass
class FilterStats:
    received: int = 0
    passed: int = 0
    filtered: int = 0
    filtered_by_rule: dict[str, int] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Stage
# ---------------------------------------------------------------------------


class FilteringStage(PipelineStage):
    """Evaluates tag read events against a configurable set of filter rules.

    Rules are combined with AND (all must pass) or OR (any must pass) logic.
    Per-rule rejection counts are tracked for observability.
    """

    def __init__(self, config: FilterConfig, logger: Any | None = None) -> None:
        self.config = config
        self._log = logger or structlog.get_logger(__name__)
        self._stats = FilterStats()

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        """Filter a batch of events according to the configured rules."""
        if not self.config.enabled:
            return events

        result: list[TagReadEvent] = []

        for event in events:
            self._stats.received += 1
            filter_reads_received_total.inc()

            passed, rejecting_rule = self._evaluate_event(event)

            if passed:
                self._stats.passed += 1
                filter_reads_passed_total.inc()
                result.append(event)
            else:
                self._stats.filtered += 1
                label = rejecting_rule if rejecting_rule is not None else "_or_no_match"
                self._stats.filtered_by_rule[label] = (
                    self._stats.filtered_by_rule.get(label, 0) + 1
                )
                filter_reads_filtered_total.labels(rule_name=label).inc()

        return result

    def _evaluate_event(self, event: TagReadEvent) -> tuple[bool, str | None]:
        """Evaluate a single event against all rules.

        Returns (passed, rejecting_rule_name).
        - For AND: rejecting_rule_name is the first rule that returned False.
        - For OR: rejecting_rule_name is None when all rules failed (no single cause).
        - When passed: rejecting_rule_name is always None.
        """
        if not self.config.rules:
            return True, None

        if self.config.logic == "AND":
            for rule in self.config.rules:
                if not rule.evaluate(event):
                    return False, rule.name
            return True, None
        else:  # OR
            for rule in self.config.rules:
                if rule.evaluate(event):
                    return True, None
            return False, None

    def get_stats(self) -> dict[str, Any]:
        """Return a copy of the current filter statistics."""
        return asdict(self._stats)
