"""Health check endpoints."""

from __future__ import annotations

from fastapi import APIRouter

router = APIRouter(tags=["health"])


@router.get("/health")
async def health() -> dict:
    """Basic liveness check."""
    return {"status": "ok"}


@router.get("/ready")
async def ready() -> dict:
    """Readiness check — verifies dependencies are available."""
    # TODO: check database and MQTT connectivity
    return {"status": "ready"}
