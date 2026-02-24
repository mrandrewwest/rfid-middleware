"""Example plugin: Triggers alerts based on configurable thresholds.

Monitors tag read events and triggers alerts when conditions are met.
Alerts are logged and optionally sent to a webhook URL.

Configuration:
    rules:
      - type: "rssi_anomaly"
        min_rssi: -30.0     # unusually strong signal
        alert_message: "Tag unusually close to antenna"
      - type: "unexpected_zone"
        expected_zones: ["dock-door-1", "staging-area"]
        alert_message: "Tag read in unexpected zone"
    webhook_url: str | null -- optional URL to POST alerts to
    cooldown_seconds: float (default: 60.0) -- suppress repeat alerts for same EPC

YAML example::

    pipeline:
      stages:
        - name: threshold-alerts
          type: plugin
          file: examples/threshold_alert.py
          class_name: ThresholdAlertPlugin
          enabled: true
          config:
            webhook_url: "http://192.168.1.50:9090/alerts"
            cooldown_seconds: 60.0
            rules:
              - type: rssi_anomaly
                min_rssi: -30.0
                alert_message: "Tag unusually close to antenna"
              - type: unexpected_zone
                expected_zones:
                  - dock-door-1
                  - staging-area
                alert_message: "Tag read in unexpected zone"
"""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any

from rfid_middleware.pipeline import PluginContext, PluginStage, TagReadEvent


class ThresholdAlertPlugin(PluginStage):
    """Evaluate tag read events against alert rules and fire notifications.

    Demonstrates:
    - Complex configuration with nested rule definitions.
    - Stateful processing (per-EPC cooldown tracking).
    - Zone map access from context for zone-aware logic.
    - Webhook integration via the shared HTTP client.
    - Enrichment data access from context.
    """

    stage_type = "threshold_alert"

    def __init__(self, config: dict[str, Any], context: PluginContext) -> None:
        super().__init__(config, context)

        self._rules: list[dict[str, Any]] = config.get("rules", [])
        self._webhook_url: str | None = config.get("webhook_url")
        self._cooldown_seconds: float = config.get("cooldown_seconds", 60.0)

        # Tracks last alert time per (epc, rule_type) to suppress duplicates.
        self._cooldowns: dict[str, float] = {}
        self._alerts_fired: int = 0
        self._alerts_suppressed: int = 0

    async def start(self) -> None:
        self._logger = self._context.logger.bind(plugin=self.name)
        self._logger.info(
            "threshold_alert_started",
            rule_count=len(self._rules),
            webhook_url=self._webhook_url,
            cooldown_seconds=self._cooldown_seconds,
        )

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        for event in events:
            for rule in self._rules:
                if self._evaluate_rule(rule, event):
                    self._handle_alert(rule, event)

        # Always pass all events through -- alerting is a side effect.
        return events

    # ------------------------------------------------------------------
    # Rule evaluation
    # ------------------------------------------------------------------

    def _evaluate_rule(self, rule: dict[str, Any], event: TagReadEvent) -> bool:
        rule_type = rule.get("type", "")

        if rule_type == "rssi_anomaly":
            return self._check_rssi_anomaly(rule, event)
        elif rule_type == "unexpected_zone":
            return self._check_unexpected_zone(rule, event)
        else:
            self._logger.warning("unknown_alert_rule_type", rule_type=rule_type)
            return False

    def _check_rssi_anomaly(
        self, rule: dict[str, Any], event: TagReadEvent
    ) -> bool:
        min_rssi = rule.get("min_rssi")
        max_rssi = rule.get("max_rssi")
        if min_rssi is not None and event.rssi >= min_rssi:
            return True
        if max_rssi is not None and event.rssi <= max_rssi:
            return True
        return False

    def _check_unexpected_zone(
        self, rule: dict[str, Any], event: TagReadEvent
    ) -> bool:
        expected = rule.get("expected_zones", [])
        if not expected:
            return False
        # Only flag events that have a zone assigned but are not in the
        # expected set.  Events without a zone are ignored (not yet mapped).
        if event.zone is None:
            return False
        return event.zone not in expected

    # ------------------------------------------------------------------
    # Alert handling
    # ------------------------------------------------------------------

    def _handle_alert(self, rule: dict[str, Any], event: TagReadEvent) -> None:
        rule_type = rule.get("type", "unknown")
        cooldown_key = f"{event.epc}:{rule_type}"
        now = time.monotonic()

        # Suppress if within cooldown window.
        last_fired = self._cooldowns.get(cooldown_key, 0.0)
        if now - last_fired < self._cooldown_seconds:
            self._alerts_suppressed += 1
            return

        self._cooldowns[cooldown_key] = now
        self._alerts_fired += 1

        alert_message = rule.get("alert_message", f"Alert: {rule_type}")

        # Look up enrichment data for additional context.
        enrichment = self._context.get_enrichment(event.epc)
        product_name = enrichment.product_name if enrichment else None

        self._logger.warning(
            "threshold_alert_fired",
            alert_message=alert_message,
            rule_type=rule_type,
            epc=event.epc,
            rssi=event.rssi,
            zone=event.zone,
            reader_name=event.reader_name,
            product_name=product_name,
        )

        if self._webhook_url:
            payload = {
                "alert_type": rule_type,
                "message": alert_message,
                "epc": event.epc,
                "rssi": event.rssi,
                "zone": event.zone,
                "reader_name": event.reader_name,
                "antenna_port": event.antenna_port,
                "timestamp": event.timestamp.isoformat(),
                "product_name": product_name,
            }
            asyncio.create_task(self._send_webhook(payload))

    async def _send_webhook(self, payload: dict[str, Any]) -> None:
        try:
            body = json.dumps(payload, default=str).encode()
            response = await self._context.http_client.post(
                self._webhook_url,  # type: ignore[arg-type]
                content=body,
                headers={"Content-Type": "application/json"},
                timeout=5.0,
            )
            response.raise_for_status()
        except Exception as exc:
            self._logger.warning(
                "alert_webhook_failed",
                url=self._webhook_url,
                error=str(exc),
            )

    def get_stats(self) -> dict[str, Any]:
        return {
            "alerts_fired": self._alerts_fired,
            "alerts_suppressed": self._alerts_suppressed,
            "active_cooldowns": len(self._cooldowns),
            "rule_count": len(self._rules),
        }
