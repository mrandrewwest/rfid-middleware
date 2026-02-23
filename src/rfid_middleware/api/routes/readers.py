"""Reader management endpoints — proxy to Impinj R700 REST API."""

from __future__ import annotations

import asyncio
from typing import Any

import structlog
from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel

from rfid_middleware.config.settings import ReaderConfig
from rfid_middleware.readers.client import ReaderClient, ReaderClientError

logger = structlog.get_logger(__name__)

router = APIRouter(prefix="/api/v1/readers", tags=["readers"])

# ---------------------------------------------------------------------------
# Module-level client cache — one ReaderClient per configured reader name.
# Clients are created lazily on first request and reused across subsequent
# calls so the underlying httpx connection pool is shared.
# ---------------------------------------------------------------------------
_clients: dict[str, ReaderClient] = {}


# ---------------------------------------------------------------------------
# Response / request schemas
# ---------------------------------------------------------------------------

class ReaderStatusResponse(BaseModel):
    """Combined configuration + live status for a single reader."""

    name: str
    host: str
    port: int
    preset: str
    antennas: list[int]
    online: bool
    details: dict[str, Any] | None = None
    error: str | None = None


class StartInventoryRequest(BaseModel):
    """Optional preset override for starting inventory."""

    preset: str | None = None


class UpdateReaderConfigRequest(BaseModel):
    """Partial reader configuration to apply (PUT semantics — full preset body)."""

    config: dict[str, Any]


class ConfigureMqttRequest(BaseModel):
    """MQTT broker target to configure on the reader."""

    broker_host: str
    broker_port: int = 1883


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _get_settings(request: Request):  # type: ignore[return]
    settings = getattr(request.app.state, "settings", None)
    if settings is None:
        raise HTTPException(status_code=503, detail="Settings not initialized")
    return settings


def _find_reader_config(request: Request, reader_name: str) -> ReaderConfig:
    settings = _get_settings(request)
    for reader in settings.readers:
        if reader.name == reader_name:
            return reader
    raise HTTPException(
        status_code=404,
        detail=f"Reader '{reader_name}' is not configured",
    )


async def _get_client(request: Request, reader_name: str) -> ReaderClient:
    """Return a connected :class:`~rfid_middleware.readers.client.ReaderClient`,
    creating and caching it lazily."""
    if reader_name not in _clients:
        config = _find_reader_config(request, reader_name)
        client = ReaderClient(config)
        await client.connect()
        _clients[reader_name] = client
    return _clients[reader_name]


def _reader_error_response(
    config: ReaderConfig, exc: ReaderClientError
) -> ReaderStatusResponse:
    """Build an offline status response for a reader that raised a client error."""
    return ReaderStatusResponse(
        name=config.name,
        host=config.host,
        port=config.port,
        preset=config.preset,
        antennas=config.antennas,
        online=False,
        error=str(exc),
    )


# ---------------------------------------------------------------------------
# GET /api/v1/readers — list all configured readers
# ---------------------------------------------------------------------------

@router.get("", response_model=list[ReaderStatusResponse])
async def list_readers(request: Request) -> list[ReaderStatusResponse]:
    """List all configured readers with their live connection status.

    Readers that are unreachable are shown as ``online: false`` rather than
    failing the entire request.  Status checks run concurrently.
    """
    settings = _get_settings(request)
    reader_configs: list[ReaderConfig] = settings.readers

    if not reader_configs:
        return []

    async def _probe(config: ReaderConfig) -> ReaderStatusResponse:
        try:
            client = ReaderClient(config)
            await client.connect()
            details = await client.get_status()
            await client.close()
            return ReaderStatusResponse(
                name=config.name,
                host=config.host,
                port=config.port,
                preset=config.preset,
                antennas=config.antennas,
                online=True,
                details=details,
            )
        except ReaderClientError as exc:
            return _reader_error_response(config, exc)

    results = await asyncio.gather(*[_probe(rc) for rc in reader_configs])
    return list(results)


# ---------------------------------------------------------------------------
# GET /api/v1/readers/{reader_name} — detail for a single reader
# ---------------------------------------------------------------------------

@router.get("/{reader_name}", response_model=ReaderStatusResponse)
async def get_reader(reader_name: str, request: Request) -> ReaderStatusResponse:
    """Return detailed status for a single reader.

    Returns HTTP 404 if the reader is not in the configuration, or HTTP 503
    if the reader is currently unreachable.
    """
    config = _find_reader_config(request, reader_name)
    try:
        client = await _get_client(request, reader_name)
        details = await client.get_status()
        return ReaderStatusResponse(
            name=config.name,
            host=config.host,
            port=config.port,
            preset=config.preset,
            antennas=config.antennas,
            online=True,
            details=details,
        )
    except ReaderClientError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc


# ---------------------------------------------------------------------------
# POST /api/v1/readers/{reader_name}/start — start inventory
# ---------------------------------------------------------------------------

@router.post("/{reader_name}/start")
async def start_inventory(
    reader_name: str,
    request: Request,
    body: StartInventoryRequest | None = None,
) -> dict[str, Any]:
    """Start an inventory session on the reader.

    The optional ``preset`` in the request body overrides the reader's
    configured default preset.
    """
    _find_reader_config(request, reader_name)
    preset = (body.preset if body is not None else None)
    try:
        client = await _get_client(request, reader_name)
        result = await client.start_inventory(preset=preset)
        logger.info("reader_inventory_started", reader=reader_name, preset=preset)
        return result or {"status": "started"}
    except ReaderClientError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc


# ---------------------------------------------------------------------------
# POST /api/v1/readers/{reader_name}/stop — stop inventory
# ---------------------------------------------------------------------------

@router.post("/{reader_name}/stop")
async def stop_inventory(
    reader_name: str,
    request: Request,
) -> dict[str, Any]:
    """Stop the currently active inventory session on the reader."""
    _find_reader_config(request, reader_name)
    try:
        client = await _get_client(request, reader_name)
        result = await client.stop_inventory()
        logger.info("reader_inventory_stopped", reader=reader_name)
        return result or {"status": "stopped"}
    except ReaderClientError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc


# ---------------------------------------------------------------------------
# GET /api/v1/readers/{reader_name}/config — get reader configuration
# ---------------------------------------------------------------------------

@router.get("/{reader_name}/config")
async def get_reader_config(
    reader_name: str,
    request: Request,
) -> dict[str, Any]:
    """Return the reader's current inventory preset configuration."""
    _find_reader_config(request, reader_name)
    try:
        client = await _get_client(request, reader_name)
        return await client.get_config()
    except ReaderClientError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc


# ---------------------------------------------------------------------------
# PUT /api/v1/readers/{reader_name}/config — update reader configuration
# ---------------------------------------------------------------------------

@router.put("/{reader_name}/config")
async def update_reader_config(
    reader_name: str,
    body: UpdateReaderConfigRequest,
    request: Request,
    confirm: bool = Query(
        False,
        description=(
            "Pass confirm=true to apply the configuration change. "
            "Without it, a preview of the proposed changes is returned."
        ),
    ),
) -> dict[str, Any]:
    """Update the reader's inventory preset configuration.

    When ``confirm=false`` (default), fetches the current configuration and
    returns a side-by-side preview without making any changes.  Pass
    ``confirm=true`` to actually apply the changes.

    This is a **write operation** — always review the preview first.
    """
    _find_reader_config(request, reader_name)
    try:
        client = await _get_client(request, reader_name)

        if not confirm:
            # Preview mode: fetch current config and show what would change.
            current = await client.get_config()
            return {
                "preview": True,
                "message": "Pass ?confirm=true to apply these changes.",
                "current": current,
                "proposed": body.config,
                "changes": {
                    k: {"from": current.get(k), "to": v}
                    for k, v in body.config.items()
                    if current.get(k) != v
                },
            }

        result = await client.update_config(body.config)
        logger.info("reader_config_updated", reader=reader_name)
        return result or {"status": "updated"}
    except ReaderClientError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc


# ---------------------------------------------------------------------------
# POST /api/v1/readers/{reader_name}/mqtt — configure MQTT on the reader
# ---------------------------------------------------------------------------

@router.post("/{reader_name}/mqtt")
async def configure_reader_mqtt(
    reader_name: str,
    body: ConfigureMqttRequest,
    request: Request,
) -> dict[str, Any]:
    """Point the reader's built-in MQTT client at the given broker.

    Convenience endpoint for onboarding new readers: after calling this, the
    reader will start publishing tag reads to the middleware's Mosquitto broker
    automatically.
    """
    _find_reader_config(request, reader_name)
    try:
        client = await _get_client(request, reader_name)
        result = await client.configure_mqtt(
            broker_host=body.broker_host,
            broker_port=body.broker_port,
        )
        logger.info(
            "reader_mqtt_configured",
            reader=reader_name,
            broker_host=body.broker_host,
            broker_port=body.broker_port,
        )
        return result or {"status": "configured"}
    except ReaderClientError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc
