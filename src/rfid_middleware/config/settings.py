"""Application settings models — loaded from YAML config + environment variables."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel
from pydantic_settings import BaseSettings

from rfid_middleware.database.retention import RetentionConfig


class MqttSettings(BaseModel):
    host: str = "mosquitto"
    port: int = 1883
    topic_pattern: str = "impinj/{reader_name}/tag_read"
    topics: list[str] = ["impinj/+/tag_read"]
    qos: int = 1
    client_id: str = "rfid-middleware"
    reconnect_interval_seconds: float = 5.0


class DatabaseSettings(BaseModel):
    url: str = "postgresql+asyncpg://rfid:rfid_dev_password@timescaledb:5432/rfid_middleware"
    pool_size: int = 10
    max_overflow: int = 20
    echo: bool = False
    retention: RetentionConfig = RetentionConfig()


class PipelineStageConfig(BaseModel):
    name: str
    type: str | None = None  # stage type key for registry lookup; defaults to name
    enabled: bool = True
    config: dict[str, Any] = {}


class PipelineSettings(BaseModel):
    stages: list[PipelineStageConfig] = []


class ReaderConfig(BaseModel):
    name: str
    host: str
    port: int = 14150
    preset: str = "max_throughput"
    antennas: list[int] = [1, 2, 3, 4]


class ApiSettings(BaseModel):
    host: str = "0.0.0.0"
    port: int = 8000


class LoggingSettings(BaseModel):
    level: str = "INFO"
    format: str = "json"


class AppSettings(BaseSettings):
    mqtt: MqttSettings = MqttSettings()
    database: DatabaseSettings = DatabaseSettings()
    pipeline: PipelineSettings = PipelineSettings()
    readers: list[ReaderConfig] = []
    api: ApiSettings = ApiSettings()
    logging: LoggingSettings = LoggingSettings()

    @classmethod
    def from_yaml(cls, path: Path) -> AppSettings:
        """Load settings from a YAML config file, with env var overrides."""
        if path.exists():
            with open(path) as f:
                data = yaml.safe_load(f) or {}
        else:
            data = {}
        return cls(**data)

    def redact(self) -> dict[str, Any]:
        """Return a copy of the settings dict with sensitive values replaced by '***'.

        Currently redacts:
        - ``database.url`` — strips the password from the PostgreSQL DSN.
        Any field whose key contains "password", "secret", or "key" (case-insensitive)
        inside a nested dict is also replaced.
        """
        data: dict[str, Any] = self.model_dump()

        # Redact database URL: replace :password@ with :***@
        if "database" in data and isinstance(data["database"].get("url"), str):
            data["database"]["url"] = re.sub(r":[^:/@]+@", ":***@", data["database"]["url"])

        # Generic deep-redact for any key that looks sensitive
        _deep_redact(data)
        return data


_SENSITIVE_KEYS = re.compile(r"(password|secret|key|token|credential)", re.IGNORECASE)


def _deep_redact(obj: Any) -> None:
    """Recursively replace values whose key name looks sensitive with '***'."""
    if not isinstance(obj, dict):
        return
    for k, v in obj.items():
        if isinstance(v, dict):
            _deep_redact(v)
        elif isinstance(v, str) and _SENSITIVE_KEYS.search(k):
            obj[k] = "***"


def load_settings(config_path: Path | None = None) -> AppSettings:
    """Load application settings from default or specified config path."""
    if config_path is None:
        config_path = Path("config/default.yaml")
    return AppSettings.from_yaml(config_path)
