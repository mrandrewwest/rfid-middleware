"""Example plugin: Logs RSSI values for every tag read.

This is the simplest possible plugin. It passes every event through
unchanged, and logs the EPC and RSSI values. Useful for debugging
antenna performance and tag read quality.

Configuration:
    log_level: "debug" | "info" (default: "debug")

YAML example::

    pipeline:
      stages:
        - name: rssi-logger
          type: plugin
          file: examples/rssi_logger.py
          class_name: RssiLoggerPlugin
          enabled: true
          config:
            log_level: debug
"""

from __future__ import annotations

from typing import Any

from rfid_middleware.pipeline import PluginContext, PluginStage, TagReadEvent


class RssiLoggerPlugin(PluginStage):
    """Log EPC and RSSI for every tag read event.

    This plugin is a pass-through: it never filters, modifies, or drops
    events.  It simply emits a structured log line for each event,
    which is useful for:

    - Verifying that the pipeline is receiving reads from all antennas.
    - Spot-checking signal strength during antenna placement.
    - Generating a human-readable event stream during development.
    """

    stage_type = "rssi_logger"

    def __init__(self, config: dict[str, Any], context: PluginContext) -> None:
        super().__init__(config, context)
        self._log_level: str = config.get("log_level", "debug")

    async def start(self) -> None:
        # Rebind logger now that the engine has set self.name.
        self._logger = self._context.logger.bind(plugin=self.name)
        self._logger.info("rssi_logger_started", log_level=self._log_level)

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        log_fn = getattr(self._logger, self._log_level, self._logger.debug)
        for event in events:
            log_fn(
                "tag_read_rssi",
                epc=event.epc,
                rssi=event.rssi,
                reader_name=event.reader_name,
                antenna_port=event.antenna_port,
                zone=event.zone,
            )
        return events
