"""System status, metrics, pipeline introspection, and config endpoints."""

from __future__ import annotations

import asyncio
import time
from typing import Any

import structlog
from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, REGISTRY, generate_latest
from pydantic import BaseModel
from sqlalchemy import text

from rfid_middleware import __version__
from rfid_middleware.api.dependencies import get_pipeline_engine
from rfid_middleware.api.schemas import PipelineStatsResponse, SystemStatusResponse
from rfid_middleware.database.session import get_session_factory as _get_sf
from rfid_middleware.pipeline.engine import PipelineEngine

logger = structlog.get_logger(__name__)

router = APIRouter(prefix="/api/v1/system", tags=["system"])


# ---------------------------------------------------------------------------
# Response schemas (local — only needed by this module)
# ---------------------------------------------------------------------------

class PipelineStageDetailResponse(BaseModel):
    """Full introspection metadata for a single pipeline stage."""

    name: str
    type: str
    enabled: bool
    config: dict[str, Any]
    stats: dict[str, Any]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

async def _check_database(session_factory) -> bool:  # type: ignore[type-arg]
    """Return True if a quick ``SELECT 1`` succeeds."""
    try:
        async with session_factory() as session:
            await session.execute(text("SELECT 1"))
        return True
    except Exception:
        return False


def _get_buffer_utilization(engine: PipelineEngine) -> float:
    """Return db_writer buffer utilisation (0.0–1.0), or 0.0 if stage absent."""
    try:
        from rfid_middleware.pipeline.stages.db_writer import DatabaseWriterStage

        writer = engine.get_stage(DatabaseWriterStage)
        if writer is not None:
            return writer.get_buffer_usage()["utilization"]
    except Exception:
        pass
    return 0.0


def _get_active_tags(engine: PipelineEngine) -> int:
    """Return live active tag count from the aggregation stage, or 0."""
    try:
        from rfid_middleware.pipeline.stages.aggregation.stage import AggregationStage

        agg = engine.get_stage(AggregationStage)
        if agg is not None:
            return agg.tag_state_store.active_count()
    except Exception:
        pass
    return 0


def _tags_per_second(uptime: float) -> float:
    """Compute average tag throughput using the Prometheus counter."""
    if uptime < 1.0:
        return 0.0
    received = REGISTRY.get_sample_value("db_writer_received_total") or 0.0
    return round(received / uptime, 2)


# ---------------------------------------------------------------------------
# GET /api/v1/system/status
# ---------------------------------------------------------------------------

@router.get("/status", response_model=SystemStatusResponse)
async def get_system_status(request: Request) -> SystemStatusResponse:
    """Aggregate health and throughput metrics for the entire system.

    Overall status logic:
    - ``"unhealthy"``  — database unreachable.
    - ``"degraded"``   — MQTT disconnected **or** db_writer buffer > 80 % full.
    - ``"healthy"``    — everything nominal.
    """
    start_time: float = getattr(request.app.state, "start_time", time.time())
    uptime = time.time() - start_time

    # MQTT
    subscriber = getattr(request.app.state, "mqtt_subscriber", None)
    mqtt_connected = subscriber.is_connected if subscriber is not None else False

    # Database
    session_factory = _get_sf()
    db_connected = await _check_database(session_factory)

    # Pipeline
    engine: PipelineEngine | None = getattr(request.app.state, "pipeline", None)
    pipeline_stages: list[PipelineStatsResponse] = []
    buffer_utilization = 0.0
    active_tags = 0

    if engine is not None:
        for info in engine.get_stages_info():
            pipeline_stages.append(
                PipelineStatsResponse(stage_name=info["name"], stats=info["stats"])
            )
        buffer_utilization = _get_buffer_utilization(engine)
        active_tags = _get_active_tags(engine)

    # Overall status determination
    if not db_connected:
        status = "unhealthy"
    elif not mqtt_connected or buffer_utilization > 0.8:
        status = "degraded"
    else:
        status = "healthy"

    return SystemStatusResponse(
        status=status,  # type: ignore[arg-type]
        uptime_seconds=round(uptime, 2),
        mqtt_connected=mqtt_connected,
        database_connected=db_connected,
        pipeline_stages=pipeline_stages,
        buffer_utilization=round(buffer_utilization, 4),
        active_tags=active_tags,
        tags_per_second=_tags_per_second(uptime),
        version=__version__,
    )


# ---------------------------------------------------------------------------
# GET /api/v1/system/metrics
# ---------------------------------------------------------------------------

@router.get("/metrics", include_in_schema=False)
async def get_metrics() -> Response:
    """Expose all Prometheus metrics in text exposition format."""
    return Response(
        content=generate_latest(REGISTRY),
        media_type=CONTENT_TYPE_LATEST,
    )


# ---------------------------------------------------------------------------
# GET /api/v1/system/pipeline
# ---------------------------------------------------------------------------

@router.get("/pipeline", response_model=list[PipelineStageDetailResponse])
async def get_pipeline_info(
    engine: PipelineEngine = Depends(get_pipeline_engine),
) -> list[PipelineStageDetailResponse]:
    """Return configuration and live stats for every pipeline stage."""
    return [
        PipelineStageDetailResponse(**info)
        for info in engine.get_stages_info()
    ]


# ---------------------------------------------------------------------------
# POST /api/v1/system/pipeline/{stage_name}/enable
# POST /api/v1/system/pipeline/{stage_name}/disable
# ---------------------------------------------------------------------------

@router.post(
    "/pipeline/{stage_name}/enable",
    response_model=PipelineStageDetailResponse,
)
async def enable_stage(
    stage_name: str,
    engine: PipelineEngine = Depends(get_pipeline_engine),
) -> PipelineStageDetailResponse:
    """Enable a pipeline stage at runtime without restarting the application."""
    stage = engine.get_stage_by_name(stage_name)
    if stage is None:
        raise HTTPException(
            status_code=404,
            detail=f"Pipeline stage '{stage_name}' not found",
        )
    stage.enabled = True
    logger.info("pipeline_stage_enabled", stage=stage_name)
    return _stage_to_response(stage)


@router.post(
    "/pipeline/{stage_name}/disable",
    response_model=PipelineStageDetailResponse,
)
async def disable_stage(
    stage_name: str,
    engine: PipelineEngine = Depends(get_pipeline_engine),
) -> PipelineStageDetailResponse:
    """Disable a pipeline stage at runtime.

    While disabled the stage is bypassed — events pass through unchanged.
    The stage's background tasks (if any) continue running so it can be
    re-enabled without a restart.
    """
    stage = engine.get_stage_by_name(stage_name)
    if stage is None:
        raise HTTPException(
            status_code=404,
            detail=f"Pipeline stage '{stage_name}' not found",
        )
    stage.enabled = False
    logger.info("pipeline_stage_disabled", stage=stage_name)
    return _stage_to_response(stage)


def _stage_to_response(stage) -> PipelineStageDetailResponse:  # type: ignore[type-arg]
    from pydantic import BaseModel as PydanticBaseModel

    stats: dict[str, Any] = (
        stage.get_stats() if hasattr(stage, "get_stats") else {}  # type: ignore[attr-defined]
    )
    config_obj = getattr(stage, "config", None) or getattr(stage, "_config", None)
    config_dict: dict[str, Any] = (
        config_obj.model_dump() if isinstance(config_obj, PydanticBaseModel) else {}
    )
    return PipelineStageDetailResponse(
        name=stage.name or type(stage).__name__,
        type=type(stage).__name__,
        enabled=stage.enabled,
        config=config_dict,
        stats=stats,
    )


# ---------------------------------------------------------------------------
# GET /api/v1/system/config
# ---------------------------------------------------------------------------

@router.get("/config")
async def get_config(request: Request) -> dict[str, Any]:
    """Return the current running configuration with sensitive values redacted.

    Passwords and secret-like fields are replaced with ``"***"``.
    """
    settings = getattr(request.app.state, "settings", None)
    if settings is None:
        raise HTTPException(status_code=503, detail="Settings not available")
    return settings.redact()


# ---------------------------------------------------------------------------
# POST /api/v1/system/retention/run
# ---------------------------------------------------------------------------

@router.post("/retention/run")
async def trigger_retention(request: Request) -> dict[str, str]:
    """Trigger an immediate data-retention cycle without waiting for the result.

    The cycle runs asynchronously.  Check logs or the ``retention_*`` Prometheus
    metrics to confirm completion.
    """
    retention_manager = getattr(request.app.state, "retention_manager", None)
    if retention_manager is None:
        raise HTTPException(status_code=503, detail="Retention manager not initialized")
    asyncio.create_task(
        retention_manager._run_retention(),  # noqa: SLF001
        name="retention_manual_run",
    )
    return {"status": "started"}
