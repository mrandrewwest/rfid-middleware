"""Async HTTP client for the Impinj R700 IoT Device Interface REST API."""

from __future__ import annotations

import httpx

from rfid_middleware.config.settings import ReaderConfig


class ReaderClient:
    """Manages communication with a single Impinj R700 reader."""

    def __init__(self, config: ReaderConfig) -> None:
        self.config = config
        self.base_url = f"https://{config.host}:{config.port}/api/v1"
        self._client: httpx.AsyncClient | None = None

    async def connect(self) -> None:
        """Initialize the HTTP client."""
        self._client = httpx.AsyncClient(
            base_url=self.base_url,
            verify=False,  # R700 uses self-signed certs
            timeout=10.0,
        )

    async def close(self) -> None:
        """Close the HTTP client."""
        if self._client:
            await self._client.aclose()
            self._client = None

    async def get_status(self) -> dict:
        """Get reader status."""
        assert self._client is not None, "Client not connected"
        response = await self._client.get("/status")
        response.raise_for_status()
        return response.json()
