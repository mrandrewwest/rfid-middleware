"""Plugin management API — list, inspect, enable/disable, reload, and validate plugins."""

from __future__ import annotations

import inspect
import sys
from datetime import datetime, timezone
from typing import Any

import structlog
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel

from rfid_middleware.api.dependencies import (
    get_pipeline_engine,
    get_plugin_loader,
    get_plugin_registry,
)
from rfid_middleware.api.schemas import PluginResponse, PluginStatsResponse
from rfid_middleware.pipeline.engine import PipelineEngine, PluginProcessingStats

logger = structlog.get_logger(__name__)

router = APIRouter(prefix="/api/v1/plugins", tags=["plugins"])


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _plugin_info_to_response(info: Any) -> PluginResponse:
    """Convert a :class:`PluginInfo` dataclass to the API response model."""
    spec = info.spec
    if spec.file is not None:
        source = f"file: {spec.file}"
    else:
        source = f"module: {spec.module}"

    return PluginResponse(
        name=info.name,
        class_name=spec.class_name,
        source=source,
        enabled=info.stage.enabled,
        status=info.status,
        loaded_at=info.loaded_at,
        error=info.error,
        event_count=info.event_count,
        config=spec.config,
    )


def _get_plugin_or_404(registry: Any, name: str) -> Any:
    """Look up a plugin in the registry or raise HTTP 404."""
    info = registry.get(name)
    if info is None:
        raise HTTPException(status_code=404, detail=f"Plugin '{name}' not found")
    return info


# ---------------------------------------------------------------------------
# GET /api/v1/plugins/available
# ---------------------------------------------------------------------------


@router.get("/available")
async def list_available_plugins(
    loader: Any = Depends(get_plugin_loader),
    registry: Any = Depends(get_plugin_registry),
) -> list[dict[str, Any]]:
    """List plugin files in the plugin directory and their load status.

    Scans the configured plugin directory for ``.py`` files and reports
    which ones are currently loaded into the pipeline.
    """
    if loader is None:
        raise HTTPException(
            status_code=503,
            detail="Plugin loader not available — plugins may be disabled",
        )

    loaded_files: set[str] = set()
    for info in registry.list_plugins():
        if info.spec.file is not None:
            loaded_files.add(info.spec.file)

    result: list[dict[str, Any]] = []
    for path in loader.scan_directory():
        result.append({"file": path.name, "loaded": path.name in loaded_files})

    return result


# ---------------------------------------------------------------------------
# POST /api/v1/plugins/validate
# ---------------------------------------------------------------------------


class ValidatePluginRequest(BaseModel):
    """Request body for the plugin validation endpoint."""

    name: str
    type: str = "plugin"
    module: str | None = None
    file: str | None = None
    class_name: str
    enabled: bool = True
    config: dict[str, Any] = {}


@router.post("/validate")
async def validate_plugin(
    body: ValidatePluginRequest,
    loader: Any = Depends(get_plugin_loader),
) -> dict[str, Any]:
    """Validate a plugin without loading it into the pipeline.

    Performs module resolution and class validation (steps 1-3 of the loader)
    but does **not** instantiate the class or register it in the pipeline.
    """
    if loader is None:
        raise HTTPException(
            status_code=503,
            detail="Plugin loader not available — plugins may be disabled",
        )

    from rfid_middleware.pipeline.plugin_base import PluginStage
    from rfid_middleware.pipeline.plugins.spec import PluginSpec

    errors: list[str] = []
    resolved_class_name: str = body.class_name
    methods: list[str] = []

    try:
        spec = PluginSpec(
            name=body.name,
            type=body.type,
            module=body.module,
            file=body.file,
            class_name=body.class_name,
            enabled=body.enabled,
            config=body.config,
        )
    except Exception as exc:
        return {"valid": False, "errors": [str(exc)], "class_name": body.class_name, "methods": []}

    # Step 1: Resolve the module.
    try:
        if spec.file is not None:
            module = loader._load_from_file(spec)
        else:
            module = loader._load_from_module(spec)
    except Exception as exc:
        errors.append(str(exc))
        return {"valid": False, "errors": errors, "class_name": body.class_name, "methods": []}

    # Step 2: Find the class.
    cls = getattr(module, spec.class_name, None)
    if cls is None:
        source = spec.file or spec.module
        errors.append(f"class '{spec.class_name}' not found in '{source}'")
        return {"valid": False, "errors": errors, "class_name": body.class_name, "methods": []}

    resolved_class_name = cls.__name__

    # Collect public methods for reporting.
    for name, _ in inspect.getmembers(cls, predicate=inspect.isfunction):
        if not name.startswith("_"):
            methods.append(name)

    # Step 3: Validate the class.
    try:
        loader._validate_class(spec.name, cls)
    except Exception as exc:
        errors.append(str(exc))

    return {
        "valid": len(errors) == 0,
        "errors": errors,
        "class_name": resolved_class_name,
        "methods": sorted(methods),
    }


# ---------------------------------------------------------------------------
# GET /api/v1/plugins
# ---------------------------------------------------------------------------


@router.get("", response_model=list[PluginResponse])
async def list_plugins(
    registry: Any = Depends(get_plugin_registry),
) -> list[PluginResponse]:
    """List all loaded plugins with their current status."""
    return [_plugin_info_to_response(info) for info in registry.list_plugins()]


# ---------------------------------------------------------------------------
# GET /api/v1/plugins/{name}
# ---------------------------------------------------------------------------


@router.get("/{name}", response_model=PluginResponse)
async def get_plugin(
    name: str,
    registry: Any = Depends(get_plugin_registry),
) -> PluginResponse:
    """Get details for a single loaded plugin."""
    info = _get_plugin_or_404(registry, name)
    return _plugin_info_to_response(info)


# ---------------------------------------------------------------------------
# GET /api/v1/plugins/{name}/stats
# ---------------------------------------------------------------------------


@router.get("/{name}/stats", response_model=PluginStatsResponse)
async def get_plugin_stats(
    name: str,
    registry: Any = Depends(get_plugin_registry),
    engine: PipelineEngine = Depends(get_pipeline_engine),
) -> PluginStatsResponse:
    """Get processing statistics for a plugin stage.

    Stats are tracked by the pipeline engine's per-stage instrumentation,
    not by the plugins themselves.
    """
    _get_plugin_or_404(registry, name)

    pstats: PluginProcessingStats | None = engine.get_plugin_stats(name)
    if pstats is None:
        return PluginStatsResponse(
            name=name,
            events_processed=0,
            events_passed=0,
            events_filtered=0,
            errors=0,
            avg_process_time_ms=0.0,
            last_error=None,
            last_error_at=None,
        )

    avg_ms = 0.0
    if pstats.process_calls > 0:
        avg_ms = round(
            (pstats.total_process_time_seconds / pstats.process_calls) * 1000.0, 3
        )

    return PluginStatsResponse(
        name=name,
        events_processed=pstats.events_processed,
        events_passed=pstats.events_passed,
        events_filtered=pstats.events_filtered,
        errors=pstats.errors,
        avg_process_time_ms=avg_ms,
        last_error=pstats.last_error,
        last_error_at=pstats.last_error_at,
    )


# ---------------------------------------------------------------------------
# POST /api/v1/plugins/{name}/enable
# ---------------------------------------------------------------------------


@router.post("/{name}/enable", response_model=PluginResponse)
async def enable_plugin(
    name: str,
    registry: Any = Depends(get_plugin_registry),
    engine: PipelineEngine = Depends(get_pipeline_engine),
) -> PluginResponse:
    """Enable a disabled plugin stage.

    Resets the consecutive-error counter so the plugin gets a fresh start.
    Returns HTTP 400 if the plugin is in error state from auto-disable — use
    the ``/reload`` endpoint to recover from errors.
    """
    info = _get_plugin_or_404(registry, name)

    if info.status == "error":
        raise HTTPException(
            status_code=400,
            detail=(
                f"Plugin '{name}' is in error state and cannot be enabled "
                "without reloading. Use POST /{name}/reload to reload it."
            ),
        )

    if not engine.enable_stage(name):
        raise HTTPException(
            status_code=404, detail=f"Plugin '{name}' not found in pipeline"
        )

    info.status = "active"
    info.error = None

    return _plugin_info_to_response(info)


# ---------------------------------------------------------------------------
# POST /api/v1/plugins/{name}/disable
# ---------------------------------------------------------------------------


@router.post("/{name}/disable", response_model=PluginResponse)
async def disable_plugin(
    name: str,
    registry: Any = Depends(get_plugin_registry),
    engine: PipelineEngine = Depends(get_pipeline_engine),
) -> PluginResponse:
    """Disable a plugin stage.

    While disabled the stage is bypassed — events pass through unchanged.
    The plugin can be re-enabled with ``POST /{name}/enable``.
    """
    info = _get_plugin_or_404(registry, name)

    if not engine.disable_stage(name):
        raise HTTPException(
            status_code=404, detail=f"Plugin '{name}' not found in pipeline"
        )

    info.status = "disabled"

    return _plugin_info_to_response(info)


# ---------------------------------------------------------------------------
# POST /api/v1/plugins/{name}/reload
# ---------------------------------------------------------------------------


@router.post("/{name}/reload", response_model=PluginResponse)
async def reload_plugin(
    name: str,
    registry: Any = Depends(get_plugin_registry),
    engine: PipelineEngine = Depends(get_pipeline_engine),
    loader: Any = Depends(get_plugin_loader),
) -> PluginResponse:
    """Hot-reload a plugin from its source file or module.

    Stops the current plugin instance, re-loads the class from disk,
    replaces the stage in the pipeline, starts the new instance, and
    updates the registry.

    On failure the old plugin instance remains active — the pipeline is
    never left with a gap.
    """
    if loader is None:
        raise HTTPException(
            status_code=503,
            detail="Plugin loader not available — plugins may be disabled",
        )

    info = _get_plugin_or_404(registry, name)
    old_stage = info.stage
    spec = info.spec

    # Invalidate the cached module so importlib picks up changes from disk.
    if spec.file is not None:
        stem = spec.file.replace("-", "_").removesuffix(".py")
        module_name = f"rfid_plugin_{stem}"
    else:
        module_name = spec.module  # type: ignore[assignment]

    if module_name and module_name in sys.modules:
        del sys.modules[module_name]

    try:
        new_stage = loader.load(spec)
        new_stage.name = name
    except Exception as exc:
        logger.error("plugin_reload_load_failed", name=name, error=str(exc))
        raise HTTPException(
            status_code=500,
            detail=f"Failed to reload plugin '{name}': {exc}",
        ) from exc

    # Stop the old stage.
    try:
        await old_stage.stop()
    except Exception:
        logger.warning("plugin_reload_old_stop_failed", name=name, exc_info=True)

    # Replace in the pipeline engine.
    if not engine.replace_plugin_stage(name, new_stage):
        # Should not happen — the plugin was found in the registry.
        raise HTTPException(
            status_code=500,
            detail=f"Plugin '{name}' not found in pipeline stage list",
        )

    # Start the new stage.
    try:
        await new_stage.start()
    except Exception as exc:
        logger.error(
            "plugin_reload_start_failed", name=name, error=str(exc), exc_info=True
        )
        # Roll back: put the old stage back.
        engine.replace_plugin_stage(name, old_stage)
        try:
            await old_stage.start()
        except Exception:
            logger.warning("plugin_reload_rollback_start_failed", name=name, exc_info=True)
        raise HTTPException(
            status_code=500,
            detail=f"New plugin instance failed to start: {exc}. Old instance restored.",
        ) from exc

    # Update the registry.
    info.stage = new_stage
    info.status = "active"
    info.error = None
    info.loaded_at = datetime.now(timezone.utc)
    info.event_count = 0

    # Reset engine stats for this plugin.
    engine._consecutive_errors.pop(name, None)
    engine._plugin_stats[name] = PluginProcessingStats()

    logger.info("plugin_reloaded", name=name, class_name=spec.class_name)
    return _plugin_info_to_response(info)
