"""Example plugin: Forwards tag read events to an HTTP endpoint.

Posts a JSON payload to a configured URL for every event that
passes through. Useful for integrating with other local systems
(WMS, ERP, custom dashboards).

Configuration:
    url: str (required) -- target URL
    method: "POST" | "PUT" (default: "POST")
    timeout_seconds: float (default: 5.0)
    include_enrichment: bool (default: true)
    batch_size: int (default: 1) -- buffer and send in batches
    filter_zones: list[str] | null -- only forward events from these zones

YAML example::

    pipeline:
      stages:
        - name: wms-forwarder
          type: plugin
          file: examples/http_forwarder.py
          class_name: HttpForwarderPlugin
          enabled: true
          config:
            url: "http://192.168.1.50:8080/api/tag-reads"
            method: POST
            timeout_seconds: 5.0
            include_enrichment: true
            batch_size: 10
            filter_zones:
              - dock-door-1
              - staging-area
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone
from typing import Any

from rfid_middleware.pipeline import PluginContext, PluginStage, TagReadEvent

_VALID_METHODS = frozenset({"POST", "PUT"})


class HttpForwarderPlugin(PluginStage):
    """Forward tag read events to an external HTTP endpoint.

    Demonstrates:
    - Using ``self.context.http_client`` for async HTTP calls.
    - Buffering events and sending in batches for efficiency.
    - Zone-based filtering using ``event.zone``.
    - Graceful error handling that never blocks the pipeline.
    - Background flush via ``start()`` / ``stop()`` lifecycle.
    """

    stage_type = "http_forwarder"

    def __init__(self, config: dict[str, Any], context: PluginContext) -> None:
        super().__init__(config, context)

        self._url: str = config.get("url", "")
        if not self._url:
            raise ValueError("'url' is required in http_forwarder config")

        method = config.get("method", "POST").upper()
        if method not in _VALID_METHODS:
            raise ValueError(
                f"Invalid method '{method}'. Must be one of: {', '.join(sorted(_VALID_METHODS))}"
            )
        self._method: str = method

        self._timeout: float = config.get("timeout_seconds", 5.0)
        self._include_enrichment: bool = config.get("include_enrichment", True)
        self._batch_size: int = max(1, config.get("batch_size", 1))
        self._filter_zones: frozenset[str] | None = None
        zones = config.get("filter_zones")
        if zones:
            self._filter_zones = frozenset(zones)

        self._buffer: list[dict[str, Any]] = []
        self._flush_task: asyncio.Task[None] | None = None
        self._sent_count: int = 0
        self._error_count: int = 0

    async def start(self) -> None:
        self._logger = self._context.logger.bind(plugin=self.name)
        # Start a background loop that flushes partial batches periodically.
        self._flush_task = asyncio.create_task(
            self._flush_loop(), name=f"{self.name}_flush"
        )
        self._logger.info(
            "http_forwarder_started",
            url=self._url,
            method=self._method,
            batch_size=self._batch_size,
            filter_zones=list(self._filter_zones) if self._filter_zones else None,
        )

    async def stop(self) -> None:
        if self._flush_task is not None:
            self._flush_task.cancel()
            try:
                await self._flush_task
            except asyncio.CancelledError:
                pass
        # Flush any remaining buffered events.
        if self._buffer:
            await self._send_batch(self._buffer)
            self._buffer.clear()
        self._logger.info(
            "http_forwarder_stopped",
            total_sent=self._sent_count,
            total_errors=self._error_count,
        )

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        for event in events:
            # Apply zone filter if configured.
            if self._filter_zones and event.zone not in self._filter_zones:
                continue

            self._buffer.append(self._event_to_payload(event))

            if len(self._buffer) >= self._batch_size:
                batch = self._buffer[:]
                self._buffer.clear()
                # Fire-and-forget so we don't slow the pipeline.
                asyncio.create_task(self._send_batch(batch))

        # Always return all events unchanged -- forwarding is a side effect.
        return events

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _event_to_payload(self, event: TagReadEvent) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "epc": event.epc,
            "rssi": event.rssi,
            "reader_name": event.reader_name,
            "antenna_port": event.antenna_port,
            "timestamp": event.timestamp.isoformat(),
            "zone": event.zone,
        }
        if self._include_enrichment and event.enrichment is not None:
            payload["enrichment"] = event.enrichment.model_dump()
        return payload

    async def _send_batch(self, batch: list[dict[str, Any]]) -> None:
        body = json.dumps({"events": batch}, default=str).encode()
        headers = {"Content-Type": "application/json"}

        try:
            response = await self._context.http_client.request(
                self._method,
                self._url,
                content=body,
                headers=headers,
                timeout=self._timeout,
            )
            response.raise_for_status()
            self._sent_count += len(batch)
        except Exception as exc:
            self._error_count += 1
            self._logger.warning(
                "http_forward_failed",
                url=self._url,
                batch_size=len(batch),
                error=str(exc),
            )

    async def _flush_loop(self) -> None:
        """Periodically flush partial batches so events don't sit in the
        buffer indefinitely when traffic is low."""
        try:
            while True:
                await asyncio.sleep(2.0)
                if self._buffer:
                    batch = self._buffer[:]
                    self._buffer.clear()
                    await self._send_batch(batch)
        except asyncio.CancelledError:
            return

    def get_stats(self) -> dict[str, Any]:
        return {
            "sent": self._sent_count,
            "errors": self._error_count,
            "buffered": len(self._buffer),
            "url": self._url,
        }
