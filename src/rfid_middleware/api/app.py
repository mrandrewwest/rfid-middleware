"""FastAPI application factory."""

from __future__ import annotations

from fastapi import FastAPI

from rfid_middleware.api.routes.health import router as health_router


def create_app() -> FastAPI:
    """Create and configure the FastAPI application."""
    app = FastAPI(
        title="RFID Middleware",
        version="0.1.0",
        description="Local RFID middleware for Impinj R700 readers",
    )

    app.include_router(health_router)

    return app
