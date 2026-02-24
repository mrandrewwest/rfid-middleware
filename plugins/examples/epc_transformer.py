"""Example plugin: Transforms EPC values before downstream processing.

Use cases:
- Strip a company prefix to normalize EPCs across sources
- Add a prefix to disambiguate EPCs from different facilities
- Convert between hex encoding formats

Configuration:
    action: "strip_prefix" | "add_prefix" | "uppercase" | "lowercase"
    prefix: str (used with strip_prefix and add_prefix)

YAML example::

    pipeline:
      stages:
        - name: epc-normalizer
          type: plugin
          file: examples/epc_transformer.py
          class_name: EpcTransformerPlugin
          enabled: true
          config:
            action: strip_prefix
            prefix: "E280"
"""

from __future__ import annotations

from typing import Any

from rfid_middleware.pipeline import PluginContext, PluginStage, TagReadEvent

_VALID_ACTIONS = frozenset({"strip_prefix", "add_prefix", "uppercase", "lowercase"})


class EpcTransformerPlugin(PluginStage):
    """Transform EPC values in-place as they flow through the pipeline.

    Demonstrates:
    - Event mutation (modifying ``event.epc`` directly).
    - Config validation at construction time.
    - Defensive error handling per event.
    """

    stage_type = "epc_transformer"

    def __init__(self, config: dict[str, Any], context: PluginContext) -> None:
        super().__init__(config, context)

        self._action: str = config.get("action", "uppercase")
        if self._action not in _VALID_ACTIONS:
            raise ValueError(
                f"Invalid action '{self._action}'. "
                f"Must be one of: {', '.join(sorted(_VALID_ACTIONS))}"
            )

        self._prefix: str = config.get("prefix", "")
        if self._action in ("strip_prefix", "add_prefix") and not self._prefix:
            raise ValueError(
                f"Action '{self._action}' requires a non-empty 'prefix' config value"
            )

        self._transformed_count: int = 0
        self._error_count: int = 0

    async def start(self) -> None:
        self._logger = self._context.logger.bind(plugin=self.name)
        self._logger.info(
            "epc_transformer_started",
            action=self._action,
            prefix=self._prefix,
        )

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        for event in events:
            try:
                event.epc = self._transform(event.epc)
                self._transformed_count += 1
            except Exception as exc:
                self._error_count += 1
                self._logger.warning(
                    "epc_transform_error",
                    epc=event.epc,
                    action=self._action,
                    error=str(exc),
                )
        return events

    def _transform(self, epc: str) -> str:
        if self._action == "strip_prefix":
            if epc.startswith(self._prefix):
                return epc[len(self._prefix) :]
            return epc
        elif self._action == "add_prefix":
            if epc.startswith(self._prefix):
                return epc
            return self._prefix + epc
        elif self._action == "uppercase":
            return epc.upper()
        elif self._action == "lowercase":
            return epc.lower()
        return epc

    def get_stats(self) -> dict[str, Any]:
        return {
            "transformed": self._transformed_count,
            "errors": self._error_count,
            "action": self._action,
            "prefix": self._prefix,
        }
