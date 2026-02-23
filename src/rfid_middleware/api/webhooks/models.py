"""Webhook configuration and delivery statistics models."""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field, field_validator


class WebhookFilters(BaseModel):
    """Optional filters that narrow which events trigger a webhook delivery."""

    epcs: list[str] | None = None
    zones: list[str] | None = None
    categories: list[str] | None = None


_WebhookEventType = Literal["zone_entry", "zone_exit", "zone_transition", "tag_first_seen"]


class WebhookConfig(BaseModel):
    """Configuration for a registered webhook endpoint."""

    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    name: str
    url: str
    events: list[_WebhookEventType]
    filters: WebhookFilters | None = None
    enabled: bool = True
    secret: str | None = None
    retry_attempts: int = Field(default=3, ge=0, le=10)
    timeout_seconds: float = Field(default=5.0, gt=0.0, le=60.0)

    @field_validator("url")
    @classmethod
    def validate_url(cls, v: str) -> str:
        if not (v.startswith("http://") or v.startswith("https://")):
            raise ValueError("URL must start with http:// or https://")
        return v


class WebhookUpdate(BaseModel):
    """Partial-update model for PATCH /webhooks/{id}.

    All fields are optional — only those included in the request body are
    applied to the stored config (via ``model_dump(exclude_unset=True)``).
    """

    name: str | None = None
    url: str | None = None
    events: list[_WebhookEventType] | None = None
    filters: WebhookFilters | None = None
    enabled: bool | None = None
    secret: str | None = None
    retry_attempts: int | None = Field(default=None, ge=0, le=10)
    timeout_seconds: float | None = Field(default=None, gt=0.0, le=60.0)

    @field_validator("url")
    @classmethod
    def validate_url(cls, v: str | None) -> str | None:
        if v is not None and not (v.startswith("http://") or v.startswith("https://")):
            raise ValueError("URL must start with http:// or https://")
        return v


@dataclass
class WebhookDeliveryStats:
    """Per-webhook delivery counters and timing metrics."""

    total_deliveries: int = 0
    successful: int = 0
    failed: int = 0
    total_response_ms: float = 0.0
    last_delivery: datetime | None = None
    last_error: str | None = None

    @property
    def avg_response_ms(self) -> float:
        """Average response time of *successful* deliveries in milliseconds."""
        if self.successful == 0:
            return 0.0
        return self.total_response_ms / self.successful
