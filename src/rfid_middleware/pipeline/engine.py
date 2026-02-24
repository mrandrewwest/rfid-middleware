"""Pipeline engine — runs tag read events through configured processing stages."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Callable, TypeVar

import structlog

from rfid_middleware.observability.metrics import (
    pipeline_plugin_errors_total,
    pipeline_stage_process_seconds,
    plugin_errors_total,
    plugin_events_filtered_total,
    plugin_events_passed_total,
    plugin_events_processed_total,
    plugin_process_duration_seconds,
)
from rfid_middleware.pipeline.base import PipelineStage, TagReadEvent

if TYPE_CHECKING:
    from rfid_middleware.config.settings import PipelineStageConfig
    from rfid_middleware.pipeline.plugin_base import PluginStage
    from rfid_middleware.pipeline.plugins.loader import PluginLoader
    from rfid_middleware.pipeline.plugins.registry import PluginRegistry

_StageT = TypeVar("_StageT")

logger = structlog.get_logger(__name__)


# ---------------------------------------------------------------------------
# Plugin error policy
# ---------------------------------------------------------------------------


@dataclass
class PluginErrorPolicy:
    """Controls how the engine reacts when a plugin stage raises during process().

    Passed to :meth:`PipelineEngine.build_pipeline`.  Defaults are
    conservative (auto-disable after 10 consecutive failures) and match
    the YAML ``plugins.error_tolerance`` section.
    """

    #: Auto-disable the plugin after this many consecutive ``process()`` errors.
    max_consecutive_errors: int = 10

    #: When ``True``, set ``stage.enabled = False`` once
    #: *max_consecutive_errors* is reached.
    disable_on_error: bool = True

    #: When ``True``, log the batch size at the time of each plugin error.
    log_events_on_error: bool = True


@dataclass
class PluginProcessingStats:
    """Tracks processing statistics for a single plugin stage.

    Updated by the engine's ``process()`` method — plugins never touch these
    directly.
    """

    events_processed: int = 0
    events_passed: int = 0
    events_filtered: int = 0
    errors: int = 0
    total_process_time_seconds: float = 0.0
    process_calls: int = 0
    last_error: str | None = None
    last_error_at: datetime | None = None


# ---------------------------------------------------------------------------
# Built-in stage registry
# ---------------------------------------------------------------------------


def _build_dedup_stage(cfg: dict) -> PipelineStage:
    from rfid_middleware.pipeline.stages.dedup import DeduplicationStage, DedupConfig

    return DeduplicationStage(config=DedupConfig(**cfg))


def _build_filter_stage(cfg: dict) -> PipelineStage:
    from rfid_middleware.pipeline.stages.filtering import FilteringStage, FilterConfig

    return FilteringStage(config=FilterConfig(**cfg))


STAGE_BUILDERS: dict[str, Callable[[dict], PipelineStage]] = {
    "dedup": _build_dedup_stage,
    "filter": _build_filter_stage,
}


# ---------------------------------------------------------------------------
# Engine
# ---------------------------------------------------------------------------


class PipelineEngine:
    """Executes a chain of processing stages on batches of tag read events.

    Stages are ordered according to their declaration in the YAML pipeline
    config.  Built-in stages (``type: dedup``, ``type: filter``, …) and
    plugin stages (``type: plugin``) may be freely interleaved.

    Typical lifecycle::

        engine = PipelineEngine()
        await engine.build_pipeline(
            stage_configs=settings.pipeline.stages,
            built_in_factories=STAGE_BUILDERS,
            plugin_loader=loader,
            plugin_registry=registry,
        )
        await engine.start()
        # … process events …
        await engine.stop()
    """

    def __init__(self, stages: list[PipelineStage] | None = None) -> None:
        self.stages: list[PipelineStage] = stages or []
        # Names of stages that are plugins (for error-handling differentiation).
        self._plugin_names: set[str] = set()
        # Consecutive error counter per stage name — reset on success.
        self._consecutive_errors: dict[str, int] = {}
        self._error_policy: PluginErrorPolicy = PluginErrorPolicy()
        # Optional registry reference for event-count tracking and status updates.
        self._plugin_registry: PluginRegistry | None = None
        # Per-plugin processing statistics (updated by process()).
        self._plugin_stats: dict[str, PluginProcessingStats] = {}

    def get_plugin_stats(self, name: str) -> PluginProcessingStats | None:
        """Return processing stats for a plugin stage, or ``None`` if not tracked."""
        return self._plugin_stats.get(name)

    # ------------------------------------------------------------------
    # Pipeline construction
    # ------------------------------------------------------------------

    async def build_pipeline(
        self,
        stage_configs: list[PipelineStageConfig],
        built_in_factories: dict[str, Callable[[dict], PipelineStage]],
        *,
        plugin_loader: PluginLoader | None = None,
        plugin_registry: PluginRegistry | None = None,
        error_policy: PluginErrorPolicy | None = None,
    ) -> None:
        """Populate the stage list from YAML config, interleaving built-in and plugin stages.

        For each entry in *stage_configs* (in order):

        * ``type != "plugin"`` — look up in *built_in_factories* and call the
          factory to create the stage.
        * ``type == "plugin"`` — construct a :class:`PluginSpec` from the extra
          ``file``/``module``/``class_name`` fields on the config entry, then
          call *plugin_loader* to load and validate the class.

        Disabled entries (``enabled: false``) are logged and skipped.  Unknown
        built-in type strings are warned and skipped.  Failed plugin loads are
        logged at ``error`` level and skipped, but do not abort loading of
        subsequent stages.

        Parameters
        ----------
        stage_configs:
            Ordered stage declarations from ``pipeline.stages`` YAML, as
            :class:`~rfid_middleware.config.settings.PipelineStageConfig` instances.
        built_in_factories:
            Mapping of type string → factory callable.  Typically the module-level
            ``STAGE_BUILDERS`` dict, optionally augmented with runtime-dependency
            closures registered in ``main.py``.
        plugin_loader:
            A :class:`~rfid_middleware.pipeline.plugins.loader.PluginLoader` for
            resolving ``type: plugin`` entries.  When ``None``, plugin entries are
            skipped with a warning.
        plugin_registry:
            Optional :class:`~rfid_middleware.pipeline.plugins.registry.PluginRegistry`
            to record successfully loaded plugins.  Stored on ``self`` so
            :meth:`process` can update event counts and status at runtime.
        error_policy:
            Overrides the default :class:`PluginErrorPolicy`.  Typically built
            from ``settings.plugins.error_tolerance`` in ``main.py``.
        """
        from rfid_middleware.pipeline.plugins.exceptions import PluginLoadError
        from rfid_middleware.pipeline.plugins.spec import PluginSpec

        if error_policy is not None:
            self._error_policy = error_policy
        if plugin_registry is not None:
            self._plugin_registry = plugin_registry

        for stage_cfg in stage_configs:
            stage_type = stage_cfg.type or stage_cfg.name

            if not stage_cfg.enabled:
                logger.info("pipeline_stage_disabled", name=stage_cfg.name)
                continue

            if stage_type == "plugin":
                self._build_plugin_stage(
                    stage_cfg,
                    plugin_loader,
                    plugin_registry,
                    PluginSpec,
                    PluginLoadError,
                )
            else:
                self._build_builtin_stage(stage_cfg, stage_type, built_in_factories)

    def _build_builtin_stage(
        self,
        stage_cfg: PipelineStageConfig,
        stage_type: str,
        factories: dict[str, Callable[[dict], PipelineStage]],
    ) -> None:
        builder = factories.get(stage_type)
        if builder is None:
            logger.warning(
                "unknown_pipeline_stage_type",
                type=stage_type,
                name=stage_cfg.name,
            )
            return

        stage = builder(stage_cfg.config)
        stage.name = stage_cfg.name
        self.stages.append(stage)
        logger.info(
            "pipeline_stage_registered",
            type=stage_type,
            name=stage_cfg.name,
        )

    def _build_plugin_stage(
        self,
        stage_cfg: PipelineStageConfig,
        plugin_loader: PluginLoader | None,
        plugin_registry: PluginRegistry | None,
        PluginSpec: Any,
        PluginLoadError: Any,
    ) -> None:
        if plugin_loader is None:
            logger.warning(
                "pipeline_plugin_no_loader",
                name=stage_cfg.name,
                hint="set plugins.enabled=true or provide a PluginLoader",
            )
            return

        if stage_cfg.class_name is None:
            logger.error("pipeline_plugin_missing_class_name", name=stage_cfg.name)
            return

        if stage_cfg.file is None and stage_cfg.module is None:
            logger.error(
                "pipeline_plugin_missing_source",
                name=stage_cfg.name,
                hint="set either 'file' or 'module' on the stage config",
            )
            return

        try:
            spec = PluginSpec(
                name=stage_cfg.name,
                type="plugin",
                module=stage_cfg.module,
                file=stage_cfg.file,
                class_name=stage_cfg.class_name,
                enabled=True,
                config=stage_cfg.config,
            )
        except Exception as exc:
            logger.error(
                "pipeline_plugin_spec_invalid",
                name=stage_cfg.name,
                error=str(exc),
            )
            return

        try:
            stage = plugin_loader.load(spec)
            stage.name = stage_cfg.name
            self.stages.append(stage)
            self._plugin_names.add(stage_cfg.name)
            self._plugin_stats[stage_cfg.name] = PluginProcessingStats()
            if plugin_registry is not None:
                plugin_registry.register(stage_cfg.name, stage, spec, status="active")
            logger.info(
                "pipeline_plugin_registered",
                name=stage_cfg.name,
                file=stage_cfg.file,
                module=stage_cfg.module,
            )
        except PluginLoadError as exc:
            logger.error(
                "pipeline_plugin_load_failed",
                name=exc.plugin_name,
                reason=exc.reason,
            )

    # ------------------------------------------------------------------
    # Legacy factory (built-in stages only)
    # ------------------------------------------------------------------

    @classmethod
    def from_config(cls, settings: Any) -> PipelineEngine:
        """Instantiate a ``PipelineEngine`` from a ``PipelineSettings`` object.

        Only processes built-in stage types registered in ``STAGE_BUILDERS``.
        Entries with ``type: plugin`` are warned and skipped.

        .. note::
            Prefer constructing an engine with ``PipelineEngine()`` and then
            calling :meth:`build_pipeline` — it supports both built-in and
            plugin stages interleaved in the declared YAML order.
        """
        stages: list[PipelineStage] = []
        for stage_cfg in settings.stages:
            if not stage_cfg.enabled:
                logger.info("pipeline_stage_disabled", name=stage_cfg.name)
                continue

            stage_type = stage_cfg.type or stage_cfg.name
            builder = STAGE_BUILDERS.get(stage_type)
            if builder is None:
                logger.warning(
                    "unknown_pipeline_stage_type",
                    type=stage_type,
                    name=stage_cfg.name,
                )
                continue

            stage = builder(stage_cfg.config)
            stage.name = stage_cfg.name
            stages.append(stage)
            logger.info(
                "pipeline_stage_registered",
                type=stage_type,
                name=stage_cfg.name,
            )

        return cls(stages=stages)

    # ------------------------------------------------------------------
    # Stage lookup / introspection
    # ------------------------------------------------------------------

    def get_stage(self, stage_type: type[_StageT]) -> _StageT | None:
        """Return the first pipeline stage that is an instance of *stage_type*.

        Used by API route handlers to access stage-specific state (e.g. the
        aggregation stage's ``zone_map`` and ``tag_state_store``, or the
        enrichment stage's ``_cache``).  Returns ``None`` if no matching stage
        is found — callers should raise HTTP 503 in that case.
        """
        for stage in self.stages:
            if isinstance(stage, stage_type):
                return stage  # type: ignore[return-value]
        return None

    def get_stage_by_name(self, name: str) -> PipelineStage | None:
        """Return the pipeline stage whose configured ``name`` matches, or ``None``."""
        for stage in self.stages:
            if stage.name == name:
                return stage
        return None

    def get_stages_info(self) -> list[dict[str, Any]]:
        """Return introspection metadata for all pipeline stages.

        Each entry contains:

        - ``name``: configured YAML name (or class name as fallback).
        - ``type``: Python class name.
        - ``enabled``: current enabled flag (can be toggled at runtime).
        - ``is_plugin``: ``True`` when the stage was loaded as a user plugin.
        - ``config``: stage configuration as a dict.
        - ``stats``: live stats snapshot from ``get_stats()`` if available.
        - ``consecutive_errors``: consecutive error count (plugin stages only).
        """
        from pydantic import BaseModel as PydanticBaseModel

        result: list[dict[str, Any]] = []
        for stage in self.stages:
            stats: dict[str, Any] = (
                stage.get_stats()  # type: ignore[attr-defined]
                if hasattr(stage, "get_stats")
                else {}
            )
            config_obj = getattr(stage, "config", None) or getattr(stage, "_config", None)
            config_dict: dict[str, Any] = {}
            if isinstance(config_obj, PydanticBaseModel):
                config_dict = config_obj.model_dump()
            elif isinstance(config_obj, dict):
                config_dict = config_obj

            stage_name = stage.name or type(stage).__name__
            result.append(
                {
                    "name": stage_name,
                    "type": type(stage).__name__,
                    "enabled": stage.enabled,
                    "is_plugin": stage_name in self._plugin_names,
                    "config": config_dict,
                    "stats": stats,
                    "consecutive_errors": self._consecutive_errors.get(stage_name, 0),
                }
            )
        return result

    # ------------------------------------------------------------------
    # Stage mutation helpers
    # ------------------------------------------------------------------

    def add_stage(self, stage: PipelineStage) -> None:
        """Append a stage to the pipeline."""
        self.stages.append(stage)

    def register_plugin_stage(self, stage: PipelineStage) -> None:
        """Append a stage and mark it as a plugin for error-handling purposes."""
        self.stages.append(stage)
        stage_name = stage.name or type(stage).__name__
        self._plugin_names.add(stage_name)
        if stage_name not in self._plugin_stats:
            self._plugin_stats[stage_name] = PluginProcessingStats()

    def replace_plugin_stage(self, name: str, new_stage: PipelineStage) -> bool:
        """Replace a plugin stage in-place by name.  Returns ``True`` if found.

        The new stage inherits the same position in the pipeline.  The caller
        is responsible for stopping the old stage and starting the new one.
        """
        for i, stage in enumerate(self.stages):
            if stage.name == name:
                self.stages[i] = new_stage
                return True
        return False

    def enable_stage(self, name: str) -> bool:
        """Enable a pipeline stage by name.  Returns ``True`` if found."""
        stage = self.get_stage_by_name(name)
        if stage is None:
            return False
        stage.enabled = True
        # Reset consecutive error counter on manual re-enable.
        self._consecutive_errors.pop(name, None)
        logger.info("pipeline_stage_enabled", name=name)
        return True

    def disable_stage(self, name: str) -> bool:
        """Disable a pipeline stage by name.  Returns ``True`` if found."""
        stage = self.get_stage_by_name(name)
        if stage is None:
            return False
        stage.enabled = False
        logger.info("pipeline_stage_disabled_manual", name=name)
        return True

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Call ``start()`` on all stages in order.

        Plugin stage failures are non-fatal: the offending stage is disabled
        so events pass through it unchanged, and the remaining stages continue
        to start.  Built-in stage failures propagate — they indicate a
        programming or configuration error.
        """
        from rfid_middleware.pipeline.plugin_base import PluginStage

        for stage in self.stages:
            try:
                await stage.start()
            except Exception:
                if isinstance(stage, PluginStage):
                    stage_name = stage.name or type(stage).__name__
                    logger.error(
                        "plugin_start_failed",
                        name=stage_name,
                        exc_info=True,
                    )
                    stage.enabled = False
                    self._plugin_names.add(stage_name)  # ensure tracked
                    if self._plugin_registry is not None:
                        info = self._plugin_registry.get(stage_name)
                        if info is not None:
                            info.status = "error"
                            info.error = "start() raised an exception — stage disabled"
                else:
                    raise

    async def stop(self) -> None:
        """Call ``stop()`` on all stages in **reverse** order.

        Reverse order ensures terminal stages (e.g. ``db_writer``) drain
        their buffers before upstream stages stop.  All stop failures are
        caught and logged so a single broken stage cannot prevent others
        from shutting down.
        """
        for stage in reversed(self.stages):
            try:
                await stage.stop()
            except Exception:
                stage_name = stage.name or type(stage).__name__
                logger.warning(
                    "stage_stop_failed",
                    name=stage_name,
                    exc_info=True,
                )

    # ------------------------------------------------------------------
    # Event processing
    # ------------------------------------------------------------------

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        """Run events through all enabled pipeline stages in order.

        Stages with ``enabled=False`` are skipped — events flow through
        them unchanged without calling their ``process()`` method.

        **Error handling**

        * *Plugin stages*: exceptions are caught, logged at ``warning`` level,
          the consecutive-error counter is incremented, and events pass through
          to the next stage unchanged.  Once the counter reaches
          ``error_policy.max_consecutive_errors`` and
          ``error_policy.disable_on_error`` is ``True``, the stage is
          auto-disabled and marked as ``"error"`` in the registry.
        * *Built-in stages*: exceptions are caught, logged at ``error`` level,
          and events pass through unchanged.  A built-in stage exception
          indicates a programming error and should be investigated immediately.
        """
        from rfid_middleware.pipeline.plugin_base import PluginStage

        for stage in self.stages:
            if not stage.enabled:
                continue

            if not events:
                break

            stage_name = stage.name or type(stage).__name__
            is_plugin = isinstance(stage, PluginStage)
            before_count = len(events)
            t0 = time.perf_counter()

            try:
                events = await stage.process(events)
                elapsed = time.perf_counter() - t0

                pipeline_stage_process_seconds.labels(stage=stage_name).observe(elapsed)

                # Reset consecutive error counter on success.
                if is_plugin and self._consecutive_errors.get(stage_name, 0) > 0:
                    self._consecutive_errors[stage_name] = 0

                # Update plugin event count in registry.
                if is_plugin and self._plugin_registry is not None:
                    self._plugin_registry.increment_event_count(stage_name, before_count)

                # Update per-plugin processing stats and Prometheus metrics.
                if is_plugin:
                    after_count = len(events)
                    filtered_count = before_count - after_count
                    pstats = self._plugin_stats.get(stage_name)
                    if pstats is not None:
                        pstats.events_processed += before_count
                        pstats.events_passed += after_count
                        pstats.events_filtered += filtered_count
                        pstats.total_process_time_seconds += elapsed
                        pstats.process_calls += 1
                    plugin_events_processed_total.labels(plugin_name=stage_name).inc(before_count)
                    plugin_events_passed_total.labels(plugin_name=stage_name).inc(after_count)
                    if filtered_count > 0:
                        plugin_events_filtered_total.labels(plugin_name=stage_name).inc(filtered_count)
                    plugin_process_duration_seconds.labels(plugin_name=stage_name).observe(elapsed)

                logger.debug(
                    "pipeline_stage_complete",
                    stage=stage_name,
                    input_count=before_count,
                    output_count=len(events),
                    elapsed=round(elapsed, 6),
                )

            except Exception as exc:
                elapsed = time.perf_counter() - t0
                # events is still the pre-exception value — pass through unchanged.
                if is_plugin:
                    logger.warning(
                        "plugin_stage_error",
                        stage=stage_name,
                        exc_info=True,
                    )
                    if self._error_policy.log_events_on_error:
                        logger.debug(
                            "plugin_stage_error_batch_size",
                            stage=stage_name,
                            batch_size=before_count,
                        )
                    pipeline_plugin_errors_total.labels(stage=stage_name).inc()
                    plugin_errors_total.labels(plugin_name=stage_name).inc()

                    # Update per-plugin stats with error info.
                    pstats = self._plugin_stats.get(stage_name)
                    if pstats is not None:
                        pstats.errors += 1
                        pstats.events_processed += before_count
                        pstats.events_passed += before_count  # pass-through on error
                        pstats.last_error = f"{type(exc).__name__}: {exc}"
                        pstats.last_error_at = datetime.now(timezone.utc)

                    count = self._consecutive_errors.get(stage_name, 0) + 1
                    self._consecutive_errors[stage_name] = count

                    if (
                        self._error_policy.disable_on_error
                        and count >= self._error_policy.max_consecutive_errors
                    ):
                        logger.error(
                            "plugin_auto_disabled",
                            stage=stage_name,
                            consecutive_errors=count,
                        )
                        stage.enabled = False
                        if self._plugin_registry is not None:
                            info = self._plugin_registry.get(stage_name)
                            if info is not None:
                                info.status = "error"
                                info.error = (
                                    f"auto-disabled after {count} consecutive errors"
                                )
                else:
                    logger.error(
                        "pipeline_stage_error",
                        stage=stage_name,
                        exc_info=True,
                    )
                # In both cases events passes through unchanged to the next stage.

        return events
