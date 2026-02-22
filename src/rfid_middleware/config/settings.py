"""Application settings models — loaded from YAML config + environment variables."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel
from pydantic_settings import BaseSettings


class MqttSettings(BaseModel):
    host: str = "mosquitto"
    port: int = 1883
    topic_pattern: str = "impinj/{reader_name}/tag_read"
    topics: list[str] = ["impinj/+/tag_read"]
    qos: int = 1
    client_id: str = "rfid-middleware"


class DatabaseSettings(BaseModel):
    url: str = "postgresql+asyncpg://rfid:rfid_dev_password@timescaledb:5432/rfid_middleware"
    pool_size: int = 10
    max_overflow: int = 20
    echo: bool = False


class PipelineStageConfig(BaseModel):
    name: str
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


def load_settings(config_path: Path | None = None) -> AppSettings:
    """Load application settings from default or specified config path."""
    if config_path is None:
        config_path = Path("config/default.yaml")
    return AppSettings.from_yaml(config_path)
