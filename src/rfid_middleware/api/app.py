"""FastAPI application factory."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from fastapi import FastAPI

from rfid_middleware.api.routes.health import router as health_router
from rfid_middleware.api.routes.item_master import router as item_master_router
from rfid_middleware.api.routes.plugins import router as plugins_router
from rfid_middleware.api.routes.readers import router as readers_router
from rfid_middleware.api.routes.system import router as system_router
from rfid_middleware.api.routes.tag_reads import router as tag_reads_router
from rfid_middleware.api.routes.tags import router as tags_router
from rfid_middleware.api.routes.websocket import router as websocket_router
from rfid_middleware.api.routes.webhooks import router as webhooks_router
from rfid_middleware.api.routes.zones import router as zones_router
from rfid_middleware.api.ui import mount_ui


def create_app(lifespan: Callable[..., Any] | None = None) -> FastAPI:
    """Create and configure the FastAPI application."""
    app = FastAPI(
        title="RFID Middleware",
        version="0.1.0",
        description="Local RFID middleware for Impinj R700 readers",
        lifespan=lifespan,
    )

    app.include_router(health_router)
    app.include_router(item_master_router)
    app.include_router(tag_reads_router)
    app.include_router(zones_router)
    app.include_router(tags_router)
    app.include_router(system_router)
    app.include_router(plugins_router)
    app.include_router(readers_router)
    app.include_router(websocket_router)
    app.include_router(webhooks_router)

    # Mount the UI dashboard after all API routes to avoid shadowing.
    mount_ui(app)

    return app
