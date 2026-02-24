"""Application entrypoint — bootstraps all services and starts the API server."""

from __future__ import annotations

import time
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
import structlog
import uvicorn
from fastapi import FastAPI

from rfid_middleware import __version__
from rfid_middleware.api.app import create_app
from rfid_middleware.api.subscriptions import SubscriptionManager
from rfid_middleware.api.webhooks.manager import WebhookManager
from rfid_middleware.config.settings import load_settings
from rfid_middleware.database.repositories.item_master import ItemMasterRepository
from rfid_middleware.database.repositories.tag_reads import TagReadRepository
from rfid_middleware.database.repositories.zone_events import ZoneEventRepository
from rfid_middleware.database.retention import RetentionManager
from rfid_middleware.database.session import close_engine, get_session_factory, init_engine
from rfid_middleware.ingest.mqtt_subscriber import MqttSubscriber
from rfid_middleware.observability.logging import setup_logging
from rfid_middleware.pipeline import engine as pipeline_module
from rfid_middleware.pipeline.context import PluginContext
from rfid_middleware.pipeline.engine import PipelineEngine, PluginErrorPolicy
from rfid_middleware.pipeline.plugins import PluginLoader, PluginRegistry
from rfid_middleware.pipeline.stages.aggregation.stage import AggregationConfig, AggregationStage
from rfid_middleware.pipeline.stages.db_writer import DatabaseWriterStage, DbWriterConfig
from rfid_middleware.pipeline.stages.enrichment import EnrichmentConfig, EnrichmentStage

logger = structlog.get_logger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Manage application startup and shutdown."""
    settings = load_settings()

    # Initialize structured logging
    setup_logging(level=settings.logging.level, fmt=settings.logging.format)

    # Initialize database (critical — let errors propagate)
    init_engine(settings.database)
    logger.info("database_initialized")

    # Create the subscription manager — must exist before the db_writer builder is
    # registered so the closure captures it.  Stored on app.state so SSE/WS routes
    # can retrieve it via get_subscription_manager().
    subscription_manager = SubscriptionManager()
    app.state.subscription_manager = subscription_manager

    # Create the webhook manager.  Started before the pipeline so zone events
    # emitted at startup have a delivery loop ready.
    webhook_manager = WebhookManager()
    await webhook_manager.start()
    app.state.webhook_manager = webhook_manager

    # Wire the webhook manager into the subscription manager so tag reads also
    # trigger tag_first_seen webhooks.
    subscription_manager.set_webhook_manager(webhook_manager)

    # Start the data retention manager (non-critical — app still starts on failure)
    item_master_repo = ItemMasterRepository(get_session_factory())
    tag_read_repo = TagReadRepository(get_session_factory())
    zone_event_repo = ZoneEventRepository(get_session_factory())

    retention_manager = RetentionManager(
        config=settings.database.retention,
        tag_read_repo=tag_read_repo,
    )
    try:
        await retention_manager.start()
    except Exception:
        logger.exception("retention_manager_start_failed")

    # Register pipeline stage builders as closures so runtime dependencies
    # (repositories, managers) are captured and YAML ordering is preserved.

    def _build_enrichment(cfg: dict) -> EnrichmentStage:
        return EnrichmentStage(config=EnrichmentConfig(**cfg), repository=item_master_repo)

    def _build_aggregation(cfg: dict) -> AggregationStage:
        return AggregationStage(
            config=AggregationConfig(**cfg),
            zone_event_repo=zone_event_repo,
            subscription_manager=subscription_manager,
            webhook_manager=webhook_manager,
        )

    def _build_db_writer(cfg: dict) -> DatabaseWriterStage:
        return DatabaseWriterStage(
            config=DbWriterConfig(**cfg),
            repository=tag_read_repo,
            subscription_manager=subscription_manager,
        )

    pipeline_module.STAGE_BUILDERS["enrichment"] = _build_enrichment
    pipeline_module.STAGE_BUILDERS["aggregation"] = _build_aggregation
    pipeline_module.STAGE_BUILDERS["db_writer"] = _build_db_writer

    # Create plugin infrastructure.  The PluginContext and PluginLoader are
    # constructed unconditionally when plugins are enabled so that type:plugin
    # entries in pipeline.stages are handled before plugins.stages (legacy).
    plugin_registry = PluginRegistry()
    http_client = httpx.AsyncClient(timeout=5.0)
    plugin_loader: PluginLoader | None = None

    if settings.plugins.enabled:
        plugin_context = PluginContext(
            session_factory=get_session_factory(),
            tag_read_repo=tag_read_repo,
            item_master_repo=item_master_repo,
            zone_event_repo=zone_event_repo,
            http_client=http_client,
            app_settings=settings,
            logger=structlog.get_logger("rfid_middleware.plugins"),
            subscription_manager=subscription_manager,  # type: ignore[arg-type]
        )
        plugin_loader = PluginLoader(
            plugin_directory=Path(settings.plugins.directory),
            context=plugin_context,
        )

    # Build error-tolerance policy from settings.
    error_policy = PluginErrorPolicy(
        max_consecutive_errors=settings.plugins.error_tolerance.max_consecutive_errors,
        disable_on_error=settings.plugins.error_tolerance.disable_on_error,
        log_events_on_error=settings.plugins.error_tolerance.log_events_on_error,
    )

    # Build the unified pipeline.  Built-in and type:plugin entries in
    # pipeline.stages are interleaved according to their YAML declaration order.
    pipeline = PipelineEngine()
    await pipeline.build_pipeline(
        stage_configs=settings.pipeline.stages,
        built_in_factories=pipeline_module.STAGE_BUILDERS,
        plugin_loader=plugin_loader,
        plugin_registry=plugin_registry,
        error_policy=error_policy,
    )

    # Legacy: plugins.stages is an append-mode fallback for plugins that
    # should always run after all built-in stages.  Prefer type:plugin entries
    # in pipeline.stages for interleaving.
    if settings.plugins.enabled and settings.plugins.stages and plugin_loader is not None:
        successful, errors = plugin_loader.load_all(settings.plugins.stages)

        for name, stage in successful:
            spec = next(s for s in settings.plugins.stages if s.name == name)
            plugin_registry.register(name, stage, spec, status="active")
            pipeline.register_plugin_stage(stage)
            logger.info("plugin_added_to_pipeline_legacy", name=name)

        if errors:
            logger.warning(
                "plugins_failed_to_load",
                count=len(errors),
                names=[e.plugin_name for e in errors],
            )

    app.state.plugin_registry = plugin_registry
    app.state.plugin_loader = plugin_loader  # None when plugins.enabled=False

    await pipeline.start()
    app.state.pipeline = pipeline

    # Initialize MQTT subscriber (non-critical — app still starts if broker unreachable)
    try:
        subscriber = MqttSubscriber(settings.mqtt, pipeline)
        await subscriber.start()
        app.state.mqtt_subscriber = subscriber
        logger.info(
            "mqtt_subscriber_started",
            host=settings.mqtt.host,
            port=settings.mqtt.port,
        )
    except Exception:
        logger.exception("mqtt_subscriber_start_failed")
        app.state.mqtt_subscriber = None

    # Expose key objects on app.state for use by API route handlers.
    app.state.settings = settings
    app.state.retention_manager = retention_manager
    app.state.start_time = time.time()

    logger.info("middleware_started", version=__version__, mqtt_host=settings.mqtt.host)
    yield

    # Shutdown: stop MQTT first (no new events), then retention, then pipeline,
    # then webhook manager, then shared HTTP client, then DB.
    subscriber = getattr(app.state, "mqtt_subscriber", None)
    if subscriber is not None:
        logger.info("stopping_mqtt_subscriber")
        await subscriber.stop()

    logger.info("stopping_retention_manager")
    await retention_manager.stop()

    logger.info("stopping_pipeline")
    await pipeline.stop()

    logger.info("stopping_webhook_manager")
    await webhook_manager.stop()

    await http_client.aclose()

    logger.info("closing_database_engine")
    await close_engine()
    logger.info("middleware_stopped")


def main() -> None:
    """Create the app and run uvicorn."""
    settings = load_settings()

    app = create_app(lifespan=lifespan)

    uvicorn.run(
        app,
        host=settings.api.host,
        port=settings.api.port,
        log_level=settings.logging.level.lower(),
    )


if __name__ == "__main__":
    main()
