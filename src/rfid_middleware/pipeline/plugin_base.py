"""Plugin stage base class for user-defined pipeline extensions."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any

from rfid_middleware.pipeline.base import PipelineStage, TagReadEvent

if TYPE_CHECKING:
    # Imported under TYPE_CHECKING only to break the circular import that would
    # arise if settings.py -> pipeline.plugins.spec -> pipeline.__init__ ->
    # plugin_base -> pipeline.context -> config.settings (circular).
    # At runtime PluginContext is always resolved before __init__ is called,
    # so the annotation-only import is safe (from __future__ import annotations
    # makes all annotations lazy strings).
    from rfid_middleware.pipeline.context import PluginContext


class PluginStage(PipelineStage, ABC):
    """Base class for user-defined pipeline plugins.

    Plugins extend this class and implement the :meth:`process` method.
    The middleware passes a :class:`PluginContext` at construction time,
    providing controlled access to database repositories, the HTTP client,
    application configuration, and other services.

    The constructor signature ``(config: dict, context: PluginContext)`` is
    the contract that the plugin loader enforces.  Register your plugin in
    ``main.py`` using the same closure pattern as the built-in stages::

        from rfid_middleware.pipeline import engine as pipeline_module
        from rfid_middleware.pipeline.plugin_base import PluginStage
        from mypackage import MyPlugin

        pipeline_module.STAGE_BUILDERS["my_plugin"] = (
            lambda cfg: MyPlugin(cfg, plugin_context)
        )

    Example plugin::

        class RssiFilterPlugin(PluginStage):
            stage_type = "rssi_filter_plugin"

            def __init__(self, config: dict, context: PluginContext) -> None:
                super().__init__(config, context)
                self.threshold: float = config.get("threshold", -50.0)

            async def process(
                self, events: list[TagReadEvent]
            ) -> list[TagReadEvent]:
                return [e for e in events if e.rssi >= self.threshold]

    Plugins that need setup/teardown work can override :meth:`start` and
    :meth:`stop` (both default to no-ops on the base :class:`PipelineStage`).
    """

    stage_type: str = "custom"

    def __init__(self, config: dict[str, Any], context: PluginContext) -> None:
        self._config = config
        self._context = context
        # Bind plugin name for structured log lines.  Note: ``self.name``
        # is set by the engine *after* construction, so this captures the
        # class-level default ("") at init time.  Override in ``start()``
        # to rebind once the engine has populated ``self.name``.
        self._logger = context.logger.bind(plugin=self.name)

    @property
    def config(self) -> dict[str, Any]:
        """Raw config dict from the YAML stage block for this plugin."""
        return self._config

    @property
    def context(self) -> PluginContext:
        """Service bundle providing access to middleware internals."""
        return self._context

    @abstractmethod
    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        """Process a batch of tag read events.

        Return the (possibly filtered or modified) event list.  Return an
        empty list to drop all events (short-circuits the rest of the
        pipeline for this batch).
        """
        ...
