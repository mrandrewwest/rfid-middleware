"""Application entrypoint — bootstraps all services and starts the API server."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

import structlog
import uvicorn

from rfid_middleware.api.app import create_app
from rfid_middleware.config.settings import load_settings
from rfid_middleware.database.session import close_engine, init_engine
from rfid_middleware.observability.logging import setup_logging

logger = structlog.get_logger(__name__)


@asynccontextmanager
async def lifespan(app):
    """Manage application startup and shutdown."""
    settings = load_settings()

    # Initialize structured logging
    setup_logging(level=settings.logging.level, fmt=settings.logging.format)

    # Initialize database
    init_engine(settings.database)
    logger.info("database_initialized")

    # TODO: Start MQTT subscriber
    # TODO: Initialize pipeline engine

    logger.info("middleware_started", version="0.1.0")
    yield

    # Shutdown
    await close_engine()
    logger.info("middleware_stopped")


def main() -> None:
    """Create the app and run uvicorn."""
    settings = load_settings()

    app = create_app()
    app.router.lifespan_context = lifespan

    uvicorn.run(
        app,
        host=settings.api.host,
        port=settings.api.port,
        log_level=settings.logging.level.lower(),
    )


if __name__ == "__main__":
    main()
