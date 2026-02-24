"""Plugin registry — tracks loaded plugin stages and their runtime metadata."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from rfid_middleware.pipeline.plugin_base import PluginStage
    from rfid_middleware.pipeline.plugins.spec import PluginSpec


@dataclass
class PluginInfo:
    """Runtime metadata for a single loaded plugin stage.

    Stored in the :class:`PluginRegistry` and exposed via
    ``app.state.plugin_registry`` so API routes can report plugin health,
    status, and event throughput.
    """

    #: Configured name from the YAML ``plugins.stages`` block.
    name: str

    #: The live :class:`~rfid_middleware.pipeline.plugin_base.PluginStage`
    #: instance running inside the pipeline engine.
    stage: PluginStage

    #: The :class:`~rfid_middleware.pipeline.plugins.spec.PluginSpec` that
    #: produced this stage (config, file/module path, class name, etc.).
    spec: PluginSpec

    #: UTC timestamp when this plugin was successfully loaded.
    loaded_at: datetime

    #: Current operational status of the plugin.
    #: - ``"active"``   — loaded and running in the pipeline.
    #: - ``"disabled"`` — spec had ``enabled: false``; not added to pipeline.
    #: - ``"error"``    — failed to load; ``error`` carries the reason.
    status: Literal["active", "disabled", "error"]

    #: Human-readable error message when ``status == "error"``.
    error: str | None = None

    #: Total number of tag read events this plugin has processed.
    #: Incremented externally via :meth:`PluginRegistry.increment_event_count`.
    event_count: int = field(default=0)


class PluginRegistry:
    """Central registry that tracks all loaded plugins and their status.

    Populated at startup after :class:`~rfid_middleware.pipeline.plugins.PluginLoader`
    has resolved each :class:`~rfid_middleware.pipeline.plugins.spec.PluginSpec`.
    Stored on ``app.state.plugin_registry`` for read access by API routes.

    Thread-safety note: the registry is written only during startup (single
    async context); all subsequent access from route handlers is read-only,
    so no locking is required.
    """

    def __init__(self) -> None:
        self._plugins: dict[str, PluginInfo] = {}

    # ------------------------------------------------------------------
    # Mutation (startup-time only)
    # ------------------------------------------------------------------

    def register(
        self,
        name: str,
        stage: PluginStage,
        spec: PluginSpec,
        *,
        status: Literal["active", "disabled", "error"] = "active",
        error: str | None = None,
    ) -> None:
        """Register a plugin stage.

        Parameters
        ----------
        name:
            Stage name from the YAML config (used as the registry key).
        stage:
            The instantiated :class:`~rfid_middleware.pipeline.plugin_base.PluginStage`.
        spec:
            The :class:`~rfid_middleware.pipeline.plugins.spec.PluginSpec`
            that describes the plugin.
        status:
            Initial status — ``"active"`` for successfully loaded plugins,
            ``"disabled"`` for skipped ones, ``"error"`` for failures.
        error:
            Human-readable failure reason (required when ``status="error"``).
        """
        self._plugins[name] = PluginInfo(
            name=name,
            stage=stage,
            spec=spec,
            loaded_at=datetime.now(timezone.utc),
            status=status,
            error=error,
        )

    def unregister(self, name: str) -> None:
        """Remove a plugin entry from the registry.

        Does **not** stop the underlying stage or remove it from the
        pipeline engine — call the engine directly for that.  Silently
        no-ops if *name* is not registered.
        """
        self._plugins.pop(name, None)

    # ------------------------------------------------------------------
    # Read access (route handlers)
    # ------------------------------------------------------------------

    def get(self, name: str) -> PluginInfo | None:
        """Return the :class:`PluginInfo` for *name*, or ``None``."""
        return self._plugins.get(name)

    def list_plugins(self) -> list[PluginInfo]:
        """Return a snapshot list of all registered plugins."""
        return list(self._plugins.values())

    def is_loaded(self, name: str) -> bool:
        """Return ``True`` if a plugin named *name* is in the registry."""
        return name in self._plugins

    # ------------------------------------------------------------------
    # Event tracking
    # ------------------------------------------------------------------

    def increment_event_count(self, name: str, count: int = 1) -> None:
        """Increment the processed-event counter for the named plugin.

        Silently no-ops when *name* is not in the registry (e.g. after
        :meth:`unregister` or before the registry is fully populated at
        startup).
        """
        info = self._plugins.get(name)
        if info is not None:
            info.event_count += count
