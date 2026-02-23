"""Async HTTP client for the Impinj R700 IoT Device Interface REST API."""

from __future__ import annotations

from typing import Any

import httpx

from rfid_middleware.config.settings import ReaderConfig


class ReaderClientError(Exception):
    """Raised when a reader HTTP request fails.

    Carries an HTTP-style *status_code* (e.g. 503 for connection failures,
    404 for not-found, etc.) so callers can map it directly to an HTTP response.
    """

    def __init__(self, message: str, status_code: int = 503) -> None:
        super().__init__(message)
        self.status_code = status_code


class ReaderClient:
    """Manages communication with a single Impinj R700 reader.

    The underlying ``httpx.AsyncClient`` is created lazily on the first call
    to :meth:`connect` and reused across all subsequent requests so the
    connection pool is shared.  Call :meth:`close` during application shutdown
    to release the pool cleanly.

    All public methods catch ``httpx`` exceptions and re-raise them as
    :class:`ReaderClientError` so callers receive a single, predictable
    exception type instead of the full httpx hierarchy.
    """

    DEFAULT_TIMEOUT: float = 5.0

    def __init__(self, config: ReaderConfig, timeout: float | None = None) -> None:
        self.config = config
        self.base_url = f"https://{config.host}:{config.port}/api/v1"
        self._timeout = timeout if timeout is not None else self.DEFAULT_TIMEOUT
        self._client: httpx.AsyncClient | None = None

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def connect(self) -> None:
        """Initialise the underlying HTTP client (idempotent)."""
        if self._client is None:
            self._client = httpx.AsyncClient(
                base_url=self.base_url,
                verify=False,  # R700 uses self-signed TLS certificates
                timeout=self._timeout,
            )

    async def close(self) -> None:
        """Close the HTTP client and release the connection pool."""
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    async def _get_client(self) -> httpx.AsyncClient:
        """Return the client, connecting lazily if needed."""
        if self._client is None:
            await self.connect()
        assert self._client is not None  # noqa: S101 — guaranteed by connect()
        return self._client

    async def _request(
        self,
        method: str,
        path: str,
        *,
        json: Any | None = None,
        expected_status: int | None = None,
    ) -> dict[str, Any]:
        """Perform an HTTP request and return the JSON body.

        Raises :class:`ReaderClientError` on any HTTP or network error so
        callers never see raw ``httpx`` exceptions.
        """
        client = await self._get_client()
        try:
            response = await client.request(method, path, json=json)
            if expected_status is not None and response.status_code != expected_status:
                raise ReaderClientError(
                    f"Unexpected status {response.status_code} from reader "
                    f"(expected {expected_status}): {response.text[:200]}",
                    status_code=response.status_code,
                )
            response.raise_for_status()
            # Some R700 endpoints return an empty body on success (e.g. stop).
            if not response.content:
                return {}
            return response.json()
        except ReaderClientError:
            raise
        except httpx.HTTPStatusError as exc:
            raise ReaderClientError(
                f"Reader returned HTTP {exc.response.status_code}: {exc.response.text[:200]}",
                status_code=exc.response.status_code,
            ) from exc
        except httpx.TimeoutException as exc:
            raise ReaderClientError(
                f"Request to reader '{self.config.name}' timed out after {self._timeout}s",
                status_code=504,
            ) from exc
        except httpx.HTTPError as exc:
            raise ReaderClientError(
                f"Failed to connect to reader '{self.config.name}' at "
                f"{self.config.host}:{self.config.port}: {exc}",
                status_code=503,
            ) from exc

    # ------------------------------------------------------------------
    # Reader status
    # ------------------------------------------------------------------

    async def get_status(self) -> dict[str, Any]:
        """Fetch reader status (model, firmware, uptime, temperature, etc.).

        Proxies ``GET /api/v1/status`` on the R700.
        """
        return await self._request("GET", "/status")

    # ------------------------------------------------------------------
    # Inventory control
    # ------------------------------------------------------------------

    async def start_inventory(self, preset: str | None = None) -> dict[str, Any]:
        """Start inventory using the given preset name.

        Falls back to the reader's configured preset when *preset* is ``None``.
        Proxies ``POST /api/v1/profiles/inventory/presets/{preset}/start``.
        """
        effective_preset = preset or self.config.preset
        return await self._request(
            "POST", f"/profiles/inventory/presets/{effective_preset}/start"
        )

    async def stop_inventory(self) -> dict[str, Any]:
        """Stop the currently active inventory session.

        Proxies ``POST /api/v1/profiles/inventory/stop``.
        """
        return await self._request("POST", "/profiles/inventory/stop")

    # ------------------------------------------------------------------
    # Configuration
    # ------------------------------------------------------------------

    async def get_config(self) -> dict[str, Any]:
        """Return the reader's current inventory preset configuration.

        Proxies ``GET /api/v1/profiles/inventory/presets/{preset}`` for the
        reader's configured preset.
        """
        return await self._request(
            "GET", f"/profiles/inventory/presets/{self.config.preset}"
        )

    async def update_config(self, changes: dict[str, Any]) -> dict[str, Any]:
        """Apply *changes* to the reader's inventory preset configuration.

        Performs a full PUT (replace) of the preset body merged with *changes*.
        Callers should fetch the current config first to build the complete body
        for fields they are not changing.

        Proxies ``PUT /api/v1/profiles/inventory/presets/{preset}``.
        """
        return await self._request(
            "PUT",
            f"/profiles/inventory/presets/{self.config.preset}",
            json=changes,
        )

    # ------------------------------------------------------------------
    # MQTT configuration
    # ------------------------------------------------------------------

    async def configure_mqtt(
        self,
        broker_host: str,
        broker_port: int = 1883,
    ) -> dict[str, Any]:
        """Point the reader's built-in MQTT client at *broker_host*:*broker_port*.

        Convenience endpoint for onboarding new readers.
        Proxies ``POST /api/v1/mqtt/connection`` on the R700.
        """
        payload: dict[str, Any] = {
            "host": broker_host,
            "port": broker_port,
        }
        return await self._request("POST", "/mqtt/connection", json=payload)
