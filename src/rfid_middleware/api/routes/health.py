"""Health check endpoints."""

from __future__ import annotations

import structlog
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from sqlalchemy import text

from rfid_middleware import __version__
from rfid_middleware.database.session import get_session_factory

logger = structlog.get_logger(__name__)

router = APIRouter(tags=["health"])


@router.get("/health")
async def health(request: Request) -> dict:
    """Liveness check — includes MQTT connection status."""
    subscriber = getattr(request.app.state, "mqtt_subscriber", None)
    mqtt_connected = subscriber.is_connected if subscriber is not None else False
    return {
        "status": "healthy",
        "mqtt_connected": mqtt_connected,
        "version": __version__,
    }


@router.get("/ready")
async def ready(request: Request):
    """Readiness check — verifies both database and MQTT are available."""
    checks: dict[str, str] = {}

    # Database connectivity check
    try:
        session_factory = get_session_factory()
        async with session_factory() as session:
            await session.execute(text("SELECT 1"))
        checks["database"] = "ok"
    except Exception:
        checks["database"] = "unavailable"

    # MQTT connectivity check
    subscriber = getattr(request.app.state, "mqtt_subscriber", None)
    checks["mqtt"] = (
        "ok" if (subscriber is not None and subscriber.is_connected) else "unavailable"
    )

    all_ok = all(v == "ok" for v in checks.values())
    body: dict = {"status": "ready" if all_ok else "not_ready", "checks": checks}

    if not all_ok:
        return JSONResponse(status_code=503, content=body)
    return body
