# RFID Middleware — Project Guide

## Quick Start

```powershell
# First time setup (creates .env, builds images)
.\scripts\setup.ps1

# Start all services
.\scripts\start.ps1

# Stop all services
.\scripts\stop.ps1
```

Services: middleware (`:8000`), mosquitto (`:1883`), timescaledb (`:5432`)

## Tech Stack

- **Language:** Python 3.11+ (asyncio throughout)
- **Database:** PostgreSQL + TimescaleDB (containerized)
- **MQTT Broker:** Eclipse Mosquitto 2.0.21 (containerized)
- **ORM/Migrations:** SQLAlchemy 2.0 (async) + Alembic
- **API:** FastAPI + uvicorn
- **Data validation:** Pydantic v2
- **Config format:** YAML (`config/default.yaml`)
- **Logging:** structlog (JSON output)
- **Metrics:** prometheus-client
- **Containerization:** Docker Compose
- **Scripting:** PowerShell for Windows-side automation

## Project Structure

```
rfid-middleware/
├── docker-compose.yml          # 3 services: mosquitto, timescaledb, middleware
├── Dockerfile                  # Python 3.11-slim, pip install, uvicorn entrypoint
├── pyproject.toml              # Hatchling build, pinned dependencies
├── alembic.ini                 # DB migration config
├── .env.example                # Environment variable template → copy to .env
│
├── config/
│   ├── default.yaml            # All middleware settings (mqtt, db, pipeline, api, logging)
│   ├── readers/                # Per-reader YAML configs (future)
│   └── mosquitto/
│       └── mosquitto.conf
│
├── scripts/                    # PowerShell automation
│   ├── setup.ps1
│   ├── start.ps1
│   └── stop.ps1
│
├── src/rfid_middleware/
│   ├── __init__.py             # Package root, __version__
│   ├── main.py                 # Async entrypoint, FastAPI lifespan, uvicorn runner
│   │
│   ├── config/
│   │   └── settings.py         # Pydantic settings: AppSettings.from_yaml()
│   │
│   ├── readers/
│   │   └── client.py           # ReaderClient — async httpx for R700 REST API (stub)
│   │
│   ├── ingest/
│   │   └── mqtt_subscriber.py  # MqttSubscriber — aiomqtt tag read ingestion (stub)
│   │
│   ├── pipeline/
│   │   ├── base.py             # TagReadEvent model + PipelineStage ABC
│   │   └── engine.py           # PipelineEngine — chains stages in order
│   │
│   ├── database/
│   │   ├── models.py           # SQLAlchemy models: TagRead, Reader
│   │   └── session.py          # Async engine + session factory
│   │
│   ├── api/
│   │   ├── app.py              # FastAPI app factory
│   │   └── routes/
│   │       └── health.py       # GET /health, GET /ready
│   │
│   └── observability/
│       ├── logging.py          # structlog config (JSON or console)
│       └── metrics.py          # Prometheus counters + histograms
│
├── alembic/
│   ├── env.py                  # Async migration environment (asyncpg)
│   ├── script.py.mako          # Migration template
│   └── versions/               # Auto-generated migration files
│
└── tests/
    ├── conftest.py             # Fixtures: app, async client
    └── test_health.py          # Smoke tests for /health and /ready
```

## Pinned Dependencies

| Package | Version | Purpose |
|---|---|---|
| fastapi | 0.115.12 | REST API framework |
| uvicorn[standard] | 0.34.0 | ASGI server |
| sqlalchemy[asyncio] | 2.0.39 | Async ORM |
| asyncpg | 0.30.0 | PostgreSQL async driver |
| alembic | 1.14.1 | Database migrations |
| aiomqtt | 2.3.0 | Async MQTT client |
| pydantic | 2.10.6 | Data validation |
| pydantic-settings | 2.8.1 | Settings management |
| pyyaml | 6.0.2 | YAML config parsing |
| structlog | 25.1.0 | Structured logging |
| prometheus-client | 0.21.1 | Metrics |
| httpx | 0.28.1 | Async HTTP client (R700 API) |

Dev: `pytest==8.3.4`, `pytest-asyncio==0.25.3`, `pytest-cov==6.0.0`

## Architecture

```
[Impinj R700 ×N] --MQTT--> [Mosquitto :1883] --subscribe--> [Ingest]
                                                                |
                                                         [Pipeline Engine]
                                                         (dedup → filter → enrich → aggregate)
                                                                |
                                                         [TimescaleDB :5432]
                                                                |
                                                         [FastAPI :8000] --> consumers / UI
```

## Key Patterns

- **Config:** All settings in `config/default.yaml`, loaded via `AppSettings.from_yaml()` with env var overrides
- **Pipeline:** Chain-of-responsibility — implement `PipelineStage` ABC, register in YAML config
- **Database:** Async SQLAlchemy with `async_sessionmaker`, TimescaleDB hypertables for tag reads
- **Logging:** structlog with `stdlib.LoggerFactory()` — use `structlog.get_logger(__name__)`
- **API:** FastAPI app factory in `api/app.py`, routes in `api/routes/`

## Known Gotchas

- **structlog 25.x:** Use `structlog.processors.JSONRenderer()` not `structlog.JSONRenderer()`. Use `structlog.stdlib.LoggerFactory()` not `PrintLoggerFactory()` when using `filter_by_level`.
- **Docker on Windows:** Docker Desktop binary is at `C:\Program Files\Docker\Docker\resources\bin\docker.exe` — may not be on PATH in all shells.
- **R700 readers:** Use `verify=False` with httpx — readers use self-signed TLS certs.

## Coding Conventions

- Python 3.11+, `from __future__ import annotations` in all files
- asyncio throughout — no sync database or HTTP calls
- Type hints on all function signatures
- Pydantic v2 models with `model_config` (not v1 Config class)
- `pathlib.Path` for file operations
- structlog for all application logging (not stdlib `logging` directly)
