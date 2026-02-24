"""FastAPI dependency functions for route injection."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from fastapi import Depends, HTTPException, Query, Request
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from rfid_middleware.database.repositories.item_master import ItemMasterRepository
from rfid_middleware.database.repositories.tag_reads import TagReadRepository
from rfid_middleware.database.repositories.zone_events import ZoneEventRepository
from rfid_middleware.database.retention import RetentionManager
from rfid_middleware.database.session import get_session_factory as _module_get_session_factory
from rfid_middleware.ingest.mqtt_subscriber import MqttSubscriber
from rfid_middleware.pipeline.engine import PipelineEngine


def get_session_factory(request: Request) -> async_sessionmaker[AsyncSession]:  # noqa: ARG001
    """Return the async session factory initialized at startup."""
    return _module_get_session_factory()


def get_item_master_repo(
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> ItemMasterRepository:
    """Inject an ItemMasterRepository into route handlers."""
    return ItemMasterRepository(session_factory)


def get_tag_read_repo(
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> TagReadRepository:
    """Inject a TagReadRepository into route handlers."""
    return TagReadRepository(session_factory)


def get_zone_event_repo(
    session_factory: async_sessionmaker[AsyncSession] = Depends(get_session_factory),
) -> ZoneEventRepository:
    """Inject a ZoneEventRepository into route handlers."""
    return ZoneEventRepository(session_factory)


class PaginationParams:
    """Common pagination query parameters."""

    def __init__(
        self,
        skip: int = Query(0, ge=0, description="Number of records to skip"),
        limit: int = Query(50, ge=1, le=500, description="Maximum records to return"),
    ) -> None:
        self.skip = skip
        self.limit = limit


class TimeRangeParams:
    """Common time-range query parameters (ISO 8601 datetimes).

    Raises HTTP 400 if both ``since`` and ``until`` are provided but
    ``since`` is not strictly before ``until``.
    """

    def __init__(
        self,
        since: datetime | None = Query(None, description="Start of time range (ISO 8601)"),
        until: datetime | None = Query(None, description="End of time range (ISO 8601)"),
    ) -> None:
        if since is not None and until is not None and since >= until:
            raise HTTPException(
                status_code=400,
                detail="'since' must be before 'until'",
            )
        self.since = since
        self.until = until


class SortParams:
    """Common sort query parameters."""

    def __init__(
        self,
        sort_by: str = Query("timestamp", description="Field to sort by"),
        sort_order: Literal["asc", "desc"] = Query("desc", description="Sort direction"),
    ) -> None:
        self.sort_by = sort_by
        self.sort_order = sort_order


def get_pipeline_engine(request: Request) -> PipelineEngine:
    """Return the PipelineEngine stored on app.state, or raise 503."""
    engine: PipelineEngine | None = getattr(request.app.state, "pipeline", None)
    if engine is None:
        raise HTTPException(status_code=503, detail="Pipeline not initialized")
    return engine


def get_mqtt_subscriber(request: Request) -> MqttSubscriber:
    """Return the MqttSubscriber stored on app.state, or raise 503."""
    subscriber: MqttSubscriber | None = getattr(request.app.state, "mqtt_subscriber", None)
    if subscriber is None:
        raise HTTPException(status_code=503, detail="MQTT subscriber not initialized")
    return subscriber


def get_tag_state_store(request: Request) -> Any:
    """Return the aggregation TagStateStore stored on app.state, or raise 503.

    The tag state store is populated once the aggregation pipeline stage is
    wired up in ``main.py``.  Returns ``Any`` until the aggregation module
    defines a concrete type.
    """
    store: Any = getattr(request.app.state, "tag_state_store", None)
    if store is None:
        raise HTTPException(status_code=503, detail="Tag state store not initialized")
    return store


def get_retention_manager(request: Request) -> RetentionManager:
    """Return the RetentionManager stored on app.state, or raise 503."""
    manager: RetentionManager | None = getattr(request.app.state, "retention_manager", None)
    if manager is None:
        raise HTTPException(status_code=503, detail="Retention manager not initialized")
    return manager


def get_subscription_manager(request: Request) -> Any:
    """Return the SubscriptionManager stored on app.state, or raise 503.

    Returns ``Any`` to avoid a runtime import of ``SubscriptionManager`` in the
    dependency layer — the concrete type is checked at startup in ``main.py``.
    Route handlers that need the typed object can annotate with
    ``TYPE_CHECKING`` imports.
    """
    mgr: Any = getattr(request.app.state, "subscription_manager", None)
    if mgr is None:
        raise HTTPException(status_code=503, detail="Subscription manager not initialized")
    return mgr


def get_webhook_manager(request: Request) -> Any:
    """Return the WebhookManager stored on app.state, or raise 503.

    Returns ``Any`` to avoid a runtime import of ``WebhookManager`` in the
    dependency layer (imported under TYPE_CHECKING in pipeline code).
    """
    mgr: Any = getattr(request.app.state, "webhook_manager", None)
    if mgr is None:
        raise HTTPException(status_code=503, detail="Webhook manager not initialized")
    return mgr


def get_plugin_registry(request: Request) -> Any:
    """Return the PluginRegistry stored on app.state, or raise 503.

    Returns ``Any`` to avoid a runtime import in the dependency layer.
    """
    registry: Any = getattr(request.app.state, "plugin_registry", None)
    if registry is None:
        raise HTTPException(status_code=503, detail="Plugin registry not initialized")
    return registry


def get_plugin_loader(request: Request) -> Any:
    """Return the PluginLoader stored on app.state, or ``None`` if plugins disabled.

    Returns ``Any`` to avoid a runtime import in the dependency layer.
    """
    return getattr(request.app.state, "plugin_loader", None)
