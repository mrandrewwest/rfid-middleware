"""Async MQTT subscriber for Impinj R700 tag read events."""

from __future__ import annotations

import asyncio
import json

import aiomqtt
import structlog
from pydantic import ValidationError

from rfid_middleware.config.settings import MqttSettings
from rfid_middleware.ingest.models import ImpinjTagReadBatch
from rfid_middleware.observability import metrics as m
from rfid_middleware.pipeline.engine import PipelineEngine

# Number of slash-delimited parts in a valid topic: impinj / {reader_name} / tag_read
_EXPECTED_TOPIC_PARTS = 3


class MqttSubscriber:
    """Subscribes to MQTT topics and feeds parsed tag reads into the pipeline."""

    def __init__(
        self,
        settings: MqttSettings,
        pipeline: PipelineEngine,
        logger: structlog.stdlib.BoundLogger | None = None,
    ) -> None:
        self.settings = settings
        self.pipeline = pipeline
        self._log = logger if logger is not None else structlog.get_logger(__name__)
        self._connected: bool = False
        self._message_count: int = 0
        self._error_count: int = 0
        self._task: asyncio.Task | None = None

    @property
    def is_connected(self) -> bool:
        """Whether the subscriber is currently connected to the broker."""
        return self._connected

    async def start(self) -> None:
        """Create the background subscription task."""
        self._log.info(
            "mqtt_subscriber_starting",
            host=self.settings.host,
            port=self.settings.port,
        )
        self._task = asyncio.create_task(self._subscribe_loop())

    async def stop(self) -> None:
        """Cancel the subscription task and wait for it to exit cleanly."""
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._log.info(
            "mqtt_subscriber_stopped",
            messages=self._message_count,
            errors=self._error_count,
        )

    async def _subscribe_loop(self) -> None:
        """Connect, subscribe, and consume messages; reconnect on any failure."""
        while True:
            try:
                async with aiomqtt.Client(
                    hostname=self.settings.host,
                    port=self.settings.port,
                    identifier=self.settings.client_id,
                ) as client:
                    for topic in self.settings.topics:
                        await client.subscribe(topic, qos=self.settings.qos)
                    self._connected = True
                    m.mqtt_connected.set(1)
                    self._log.info(
                        "mqtt_subscribed",
                        topics=self.settings.topics,
                        host=self.settings.host,
                    )
                    async for message in client.messages:
                        await self._handle_message(message)

            except asyncio.CancelledError:
                self._connected = False
                m.mqtt_connected.set(0)
                raise

            except aiomqtt.MqttError as exc:
                self._connected = False
                m.mqtt_connected.set(0)
                self._log.warning(
                    "mqtt_connection_lost",
                    error=str(exc),
                    reconnect_in=self.settings.reconnect_interval_seconds,
                )
                await asyncio.sleep(self.settings.reconnect_interval_seconds)

            except Exception:
                self._connected = False
                m.mqtt_connected.set(0)
                self._log.exception(
                    "mqtt_unexpected_error",
                    reconnect_in=self.settings.reconnect_interval_seconds,
                )
                await asyncio.sleep(self.settings.reconnect_interval_seconds)

    async def _handle_message(self, message: aiomqtt.Message) -> None:
        """Parse and process one MQTT message; swallow all errors so the loop never dies."""
        raw = ""
        try:
            topic_parts = str(message.topic).split("/")
            if (
                len(topic_parts) != _EXPECTED_TOPIC_PARTS
                or topic_parts[0] != "impinj"
                or topic_parts[2] != "tag_read"
            ):
                self._log.warning("mqtt_unexpected_topic", topic=str(message.topic))
                return

            reader_name = topic_parts[1]
            raw = message.payload.decode("utf-8")
            data = json.loads(raw)
            batch = ImpinjTagReadBatch.model_validate(data)
            events = [read.to_tag_read_event() for read in batch.reads]
            await self.pipeline.process(events)

            self._message_count += 1
            m.mqtt_messages_received_total.labels(reader_name=reader_name).inc()
            m.tag_reads_ingested_total.labels(reader_name=reader_name).inc(len(events))

        except json.JSONDecodeError:
            self._error_count += 1
            m.mqtt_parse_errors_total.inc()
            self._log.warning("mqtt_invalid_json", topic=str(message.topic))

        except ValidationError as exc:
            self._error_count += 1
            m.mqtt_parse_errors_total.inc()
            self._log.warning(
                "mqtt_validation_error",
                topic=str(message.topic),
                payload_preview=raw[:500],
                errors=str(exc),
            )

        except Exception:
            self._error_count += 1
            self._log.exception("mqtt_handle_error", topic=str(message.topic))
