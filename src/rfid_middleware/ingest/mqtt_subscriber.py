"""Async MQTT subscriber for Impinj R700 tag read events."""

from __future__ import annotations

import asyncio
import json
from typing import AsyncIterator

import aiomqtt
import structlog

from rfid_middleware.config.settings import MqttSettings
from rfid_middleware.pipeline.base import TagReadEvent

logger = structlog.get_logger(__name__)


class MqttSubscriber:
    """Subscribes to MQTT topics and yields parsed tag read events."""

    def __init__(self, settings: MqttSettings) -> None:
        self.settings = settings
        self._client: aiomqtt.Client | None = None

    async def start(self) -> None:
        """Connect to the MQTT broker and subscribe to configured topics."""
        self._client = aiomqtt.Client(
            hostname=self.settings.host,
            port=self.settings.port,
            identifier=self.settings.client_id,
        )
        await self._client.__aenter__()
        for topic in self.settings.topics:
            await self._client.subscribe(topic, qos=self.settings.qos)
            logger.info("subscribed_to_topic", topic=topic)

    async def stop(self) -> None:
        """Disconnect from the MQTT broker."""
        if self._client:
            await self._client.__aexit__(None, None, None)
            self._client = None

    async def events(self) -> AsyncIterator[TagReadEvent]:
        """Yield tag read events from the MQTT stream."""
        assert self._client is not None, "Subscriber not started"
        async for message in self._client.messages:
            try:
                payload = json.loads(message.payload.decode())
                yield TagReadEvent(**payload)
            except Exception:
                logger.warning("invalid_tag_read_payload", topic=str(message.topic))
