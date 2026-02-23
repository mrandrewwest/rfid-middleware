"""WebhookManager — fan-out, queue, and HTTP delivery of webhook payloads."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import time
from datetime import datetime, timezone
from typing import Any

import httpx
import structlog

from rfid_middleware.api.webhooks.models import (
    WebhookConfig,
    WebhookDeliveryStats,
    WebhookFilters,
    WebhookUpdate,
)
from rfid_middleware.pipeline.base import TagReadEvent


class WebhookManager:
    """Manages registered webhooks and delivers event payloads asynchronously.

    Deliveries are enqueued on a bounded ``asyncio.Queue`` and processed by a
    background ``_delivery_loop`` task.  Each delivery is attempted up to
    ``webhook.retry_attempts + 1`` times with exponential backoff.

    When a *secret* is configured on a webhook, each delivery includes an
    ``X-Webhook-Signature: sha256=<hex>`` header containing the HMAC-SHA256
    of the raw JSON body signed with the secret.

    Usage::

        manager = WebhookManager()
        await manager.start()

        manager.register(WebhookConfig(name="my-hook", url="https://...", events=["zone_entry"]))

        # From pipeline code:
        await manager.notify("zone_entry", zone_event_dict)

        await manager.stop()
    """

    _MAX_QUEUE_SIZE: int = 10_000

    def __init__(self) -> None:
        self._log = structlog.get_logger(__name__)
        self._webhooks: dict[str, WebhookConfig] = {}
        # Queue items: (webhook_config, event_type, payload_bytes_already_serialised)
        self._delivery_queue: asyncio.Queue[tuple[WebhookConfig, str, bytes]] = asyncio.Queue(
            maxsize=self._MAX_QUEUE_SIZE
        )
        self._delivery_task: asyncio.Task | None = None
        self._stats: dict[str, WebhookDeliveryStats] = {}
        self._client: httpx.AsyncClient | None = None

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Create the shared HTTP client and start the background delivery loop."""
        self._client = httpx.AsyncClient()
        self._delivery_task = asyncio.create_task(
            self._delivery_loop(), name="webhook_delivery_loop"
        )
        self._log.info("webhook_manager_started")

    async def stop(self) -> None:
        """Cancel the delivery loop and close the HTTP client."""
        if self._delivery_task is not None:
            self._delivery_task.cancel()
            try:
                await self._delivery_task
            except asyncio.CancelledError:
                pass
        if self._client is not None:
            await self._client.aclose()
        self._log.info("webhook_manager_stopped")

    # ------------------------------------------------------------------
    # CRUD
    # ------------------------------------------------------------------

    def register(self, config: WebhookConfig) -> WebhookConfig:
        """Register a new webhook. Overwrites any existing entry with the same id."""
        self._webhooks[config.id] = config
        self._stats.setdefault(config.id, WebhookDeliveryStats())
        self._log.info(
            "webhook_registered",
            webhook_id=config.id,
            name=config.name,
            url=config.url,
            events=config.events,
        )
        return config

    def unregister(self, webhook_id: str) -> bool:
        """Remove a webhook. Returns True if it existed, False otherwise."""
        existed = webhook_id in self._webhooks
        self._webhooks.pop(webhook_id, None)
        self._stats.pop(webhook_id, None)
        if existed:
            self._log.info("webhook_unregistered", webhook_id=webhook_id)
        return existed

    def list_webhooks(self) -> list[WebhookConfig]:
        """Return all registered webhooks."""
        return list(self._webhooks.values())

    def get_webhook(self, webhook_id: str) -> WebhookConfig | None:
        """Return a webhook by ID, or None if not found."""
        return self._webhooks.get(webhook_id)

    def update_webhook(self, webhook_id: str, updates: WebhookUpdate) -> WebhookConfig | None:
        """Apply a partial update and return the updated config, or None if not found."""
        webhook = self._webhooks.get(webhook_id)
        if webhook is None:
            return None
        # Merge: start from the current dump, overlay only the explicitly set fields.
        merged = webhook.model_dump()
        for field_name, value in updates.model_dump(exclude_unset=True).items():
            merged[field_name] = value
        updated = WebhookConfig(**merged)
        self._webhooks[webhook_id] = updated
        return updated

    def get_stats(self, webhook_id: str) -> WebhookDeliveryStats | None:
        """Return delivery stats for a webhook, or None if not registered."""
        return self._stats.get(webhook_id)

    # ------------------------------------------------------------------
    # Event notification
    # ------------------------------------------------------------------

    async def notify(self, event_type: str, event: TagReadEvent | dict[str, Any]) -> None:
        """Match *event* against registered webhooks and enqueue deliveries.

        Non-blocking: uses ``put_nowait`` so the calling pipeline stage is never
        back-pressured.  Payloads are serialised to bytes here (once) so the
        delivery loop can POST them directly without a second serialisation step.
        """
        for webhook in list(self._webhooks.values()):
            if not webhook.enabled:
                continue
            if event_type not in webhook.events:
                continue
            if webhook.filters is not None and not self._matches_filters(
                webhook.filters, event_type, event
            ):
                continue
            payload_bytes = self._build_payload_bytes(event_type, event)
            try:
                self._delivery_queue.put_nowait((webhook, event_type, payload_bytes))
            except asyncio.QueueFull:
                self._log.warning(
                    "webhook_delivery_queue_full",
                    webhook_id=webhook.id,
                    event_type=event_type,
                )

    # ------------------------------------------------------------------
    # Direct delivery (used by the test endpoint)
    # ------------------------------------------------------------------

    async def deliver_direct(
        self,
        webhook: WebhookConfig,
        event_type: str,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        """Deliver *payload* directly to *webhook*, bypassing the queue.

        Returns a result dict: ``{"success", "status_code", "response_time_ms", "error"}``.
        Used by the ``POST /webhooks/{id}/test`` endpoint.
        """
        if self._client is None:
            return {
                "success": False,
                "status_code": None,
                "response_time_ms": 0.0,
                "error": "Manager not started",
            }

        payload_bytes = json.dumps(payload, default=str).encode("utf-8")
        headers = self._build_headers(webhook, event_type, payload_bytes)
        start = time.monotonic()

        try:
            response = await self._client.post(
                webhook.url,
                content=payload_bytes,
                headers=headers,
                timeout=webhook.timeout_seconds,
            )
            elapsed_ms = (time.monotonic() - start) * 1000
            return {
                "success": response.is_success,
                "status_code": response.status_code,
                "response_time_ms": round(elapsed_ms, 2),
                "error": None if response.is_success else f"HTTP {response.status_code}",
            }
        except httpx.TimeoutException:
            elapsed_ms = (time.monotonic() - start) * 1000
            return {
                "success": False,
                "status_code": None,
                "response_time_ms": round(elapsed_ms, 2),
                "error": "timeout",
            }
        except httpx.HTTPError as exc:
            elapsed_ms = (time.monotonic() - start) * 1000
            return {
                "success": False,
                "status_code": None,
                "response_time_ms": round(elapsed_ms, 2),
                "error": str(exc),
            }

    # ------------------------------------------------------------------
    # Background delivery loop
    # ------------------------------------------------------------------

    async def _delivery_loop(self) -> None:
        """Drain the delivery queue and POST each item to its target URL."""
        try:
            while True:
                webhook, event_type, payload_bytes = await self._delivery_queue.get()
                await self._deliver(webhook, event_type, payload_bytes)
        except asyncio.CancelledError:
            raise

    async def _deliver(
        self, webhook: WebhookConfig, event_type: str, payload_bytes: bytes
    ) -> bool:
        """POST *payload_bytes* to *webhook.url*, retrying on failure.

        Retry schedule: attempt 0 is immediate; subsequent attempts wait
        ``2^(attempt-1)`` seconds (1 s, 2 s, 4 s, ...).

        Returns True on success, False when all attempts are exhausted.
        """
        if self._client is None:
            return False

        headers = self._build_headers(webhook, event_type, payload_bytes)
        stats = self._stats.setdefault(webhook.id, WebhookDeliveryStats())
        last_error: str | None = None
        max_attempts = webhook.retry_attempts + 1  # initial + N retries

        for attempt in range(max_attempts):
            if attempt > 0:
                await asyncio.sleep(2 ** (attempt - 1))

            start = time.monotonic()
            try:
                response = await self._client.post(
                    webhook.url,
                    content=payload_bytes,
                    headers=headers,
                    timeout=webhook.timeout_seconds,
                )
                elapsed_ms = (time.monotonic() - start) * 1000

                if response.is_success:
                    stats.total_deliveries += 1
                    stats.successful += 1
                    stats.total_response_ms += elapsed_ms
                    stats.last_delivery = datetime.now(tz=timezone.utc)
                    self._log.info(
                        "webhook_delivered",
                        webhook_id=webhook.id,
                        event_type=event_type,
                        status_code=response.status_code,
                        attempt=attempt + 1,
                    )
                    return True

                last_error = f"HTTP {response.status_code}"
                self._log.warning(
                    "webhook_delivery_non_2xx",
                    webhook_id=webhook.id,
                    event_type=event_type,
                    status_code=response.status_code,
                    attempt=attempt + 1,
                    max_attempts=max_attempts,
                )

            except httpx.TimeoutException:
                last_error = "timeout"
                self._log.warning(
                    "webhook_delivery_timeout",
                    webhook_id=webhook.id,
                    event_type=event_type,
                    attempt=attempt + 1,
                )
            except httpx.HTTPError as exc:
                last_error = str(exc)
                self._log.warning(
                    "webhook_delivery_error",
                    webhook_id=webhook.id,
                    event_type=event_type,
                    error=last_error,
                    attempt=attempt + 1,
                )

        # All attempts exhausted.
        stats.total_deliveries += 1
        stats.failed += 1
        stats.last_delivery = datetime.now(tz=timezone.utc)
        stats.last_error = last_error
        self._log.error(
            "webhook_all_attempts_failed",
            webhook_id=webhook.id,
            event_type=event_type,
            attempts=max_attempts,
            last_error=last_error,
        )
        return False

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _matches_filters(
        self,
        filters: WebhookFilters,
        event_type: str,  # noqa: ARG002
        event: TagReadEvent | dict[str, Any],
    ) -> bool:
        """Return True if *event* passes all configured webhook filters."""
        # Extract EPC
        epc: str | None = event.get("epc") if isinstance(event, dict) else event.epc

        # Collect all zone names referenced by this event (some events have from/to).
        if isinstance(event, dict):
            relevant_zones: set[str] = {
                z
                for z in (event.get("zone"), event.get("from_zone"), event.get("to_zone"))
                if z is not None
            }
        else:
            z = getattr(event, "zone", None)
            relevant_zones = {z} if z else set()

        # Extract category from enrichment data.
        category: str | None = None
        if isinstance(event, dict):
            enrichment_data = event.get("enrichment_data")
            if isinstance(enrichment_data, dict):
                category = enrichment_data.get("category")
        else:
            enrichment = getattr(event, "enrichment", None)
            if enrichment is not None:
                category = enrichment.category

        if filters.epcs is not None and epc not in filters.epcs:
            return False
        if filters.zones is not None and not any(z in filters.zones for z in relevant_zones):
            return False
        if filters.categories is not None and (
            category is None or category not in filters.categories
        ):
            return False

        return True

    def _build_payload_bytes(
        self, event_type: str, event: TagReadEvent | dict[str, Any]
    ) -> bytes:
        payload = self._build_payload(event_type, event)
        return json.dumps(payload, default=str).encode("utf-8")

    def _build_payload(
        self, event_type: str, event: TagReadEvent | dict[str, Any]
    ) -> dict[str, Any]:
        """Build the JSON-serialisable webhook payload envelope."""
        if isinstance(event, dict):
            data: dict[str, Any] = {
                k: v.isoformat() if isinstance(v, datetime) else v
                for k, v in event.items()
            }
        else:
            enrichment = getattr(event, "enrichment", None)
            data = {
                "epc": event.epc,
                "tid": event.tid,
                "reader_name": event.reader_name,
                "antenna_port": event.antenna_port,
                "rssi": event.rssi,
                "timestamp": event.timestamp.isoformat(),
                "zone": getattr(event, "zone", None),
                "sku": enrichment.sku if enrichment else None,
                "product_name": enrichment.product_name if enrichment else None,
                "category": enrichment.category if enrichment else None,
            }

        return {
            "event_type": event_type,
            "timestamp": datetime.now(tz=timezone.utc).isoformat(),
            "data": data,
        }

    def _build_headers(
        self, webhook: WebhookConfig, event_type: str, payload_bytes: bytes
    ) -> dict[str, str]:
        """Build HTTP headers for a delivery request, including HMAC signature if configured."""
        headers: dict[str, str] = {
            "Content-Type": "application/json",
            "X-Webhook-ID": webhook.id,
            "X-Webhook-Event": event_type,
            "X-Webhook-Timestamp": datetime.now(tz=timezone.utc).isoformat(),
        }
        if webhook.secret:
            sig = hmac.new(
                webhook.secret.encode("utf-8"),
                payload_bytes,
                hashlib.sha256,
            ).hexdigest()
            headers["X-Webhook-Signature"] = f"sha256={sig}"
        return headers
