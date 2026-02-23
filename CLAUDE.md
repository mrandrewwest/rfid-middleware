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
│   ├── stop.ps1
│   ├── simulate.ps1            # Run the tag read simulator (dev tool)
│   └── test.ps1                # Run tests (-Integration, -All, -Coverage flags)
│
├── src/rfid_middleware/
│   ├── __init__.py             # Package root, __version__
│   ├── main.py                 # Async entrypoint, FastAPI lifespan, uvicorn runner
│   │
│   ├── config/
│   │   └── settings.py         # Pydantic settings: AppSettings.from_yaml(), AppSettings.redact()
│   │
│   ├── readers/
│   │   └── client.py           # ReaderClient — async httpx for R700 REST API; ReaderClientError
│   │
│   ├── ingest/
│   │   ├── models.py           # ImpinjTagReadPayload + ImpinjTagReadBatch (R700 MQTT payload parsing)
│   │   └── mqtt_subscriber.py  # MqttSubscriber — reconnecting aiomqtt loop → PipelineEngine
│   │
│   ├── pipeline/
│   │   ├── base.py             # TagReadEvent (+ zone field) + EnrichmentData + PipelineStage ABC (name, enabled)
│   │   ├── engine.py           # PipelineEngine — chains stages, from_config factory, start/stop, get_stage(), get_stage_by_name(), get_stages_info()
│   │   └── stages/
│   │       ├── __init__.py
│   │       ├── dedup.py        # DeduplicationStage: DedupConfig, DedupStats, prune loop
│   │       ├── filtering.py    # FilteringStage: 5 rule types, FilterConfig, FilterStats
│   │       ├── enrichment.py   # EnrichmentStage: item master cache, EnrichmentConfig, EnrichmentStats
│   │       ├── db_writer.py    # DatabaseWriterStage: async queue buffer, flush loop, retry, DbWriterConfig, DbWriterStats
│   │       ├── wal.py          # WriteAheadLog: file-per-batch crash recovery for db_writer
│   │       └── aggregation/
│   │           ├── __init__.py
│   │           ├── zones.py    # ZoneConfig, ZoneMap — zone config and reader→zone lookup
│   │           ├── state.py    # TagPresence, TagStateStore — in-memory live tag state
│   │           └── stage.py    # AggregationStage: zone detection, state updates, zone event emission
│   │
│   ├── database/
│   │   ├── models.py           # SQLAlchemy models: TagRead, Reader, ItemMaster, TagReadRecord, ZoneEventRecord
│   │   ├── session.py          # Async engine + session factory
│   │   ├── exceptions.py       # DuplicateEpcError, WriteError
│   │   ├── schemas.py          # Pydantic schemas: ItemMasterCreate/Update/Response/BulkImport, TagReadCreate, ZoneEventCreate
│   │   ├── retention.py        # RetentionConfig + RetentionManager — periodic TimescaleDB drop_chunks purge
│   │   └── repositories/
│   │       ├── __init__.py
│   │       ├── item_master.py  # ItemMasterRepository — CRUD + bulk_upsert
│   │       ├── tag_reads.py    # TagReadRepository — bulk_insert, time-range queries, drop_chunks retention
│   │       └── zone_events.py  # ZoneEventRepository — bulk_insert, zone/EPC queries, analytics (percentile_cont, time_bucket)
│   │
│   ├── api/
│   │   ├── app.py              # FastAPI app factory
│   │   ├── dependencies.py     # FastAPI Depends: session factory, repos, pagination/time-range/sort params, app.state accessors
│   │   ├── schemas.py          # Shared response schemas: PaginatedResponse, TagReadResponse, ZoneEventResponse, ZoneAnalyticsResponse, etc.
│   │   ├── subscriptions.py    # SubscriptionManager — fan-out for SSE and WebSocket real-time clients
│   │   ├── webhooks/
│   │   │   ├── __init__.py
│   │   │   ├── models.py       # WebhookConfig, WebhookFilters, WebhookUpdate, WebhookDeliveryStats
│   │   │   └── manager.py      # WebhookManager — in-memory CRUD, delivery queue, retry, HMAC signing
│   │   └── routes/
│   │       ├── health.py       # GET /health, GET /ready
│   │       ├── item_master.py  # CRUD + bulk/CSV import for /api/v1/items
│   │       ├── tag_reads.py    # GET /api/v1/reads, /reads/latest, /reads/stream (SSE)
│   │       ├── zones.py        # GET /api/v1/zones, /{zone}, /{zone}/events, /{zone}/analytics
│   │       ├── tags.py         # GET /api/v1/tags, /tags/search, /tags/{epc}, /{epc}/reads, /{epc}/events
│   │       ├── system.py       # GET /api/v1/system/status|metrics|pipeline|config; POST pipeline enable/disable, retention/run
│   │       ├── readers.py      # GET|POST /api/v1/readers — proxy to R700 REST API (list, start/stop, config, mqtt)
│   │       ├── websocket.py    # WS /api/v1/ws/events — real-time event stream (tag reads + zone events)
│   │       └── webhooks.py     # CRUD + test + stats for /api/v1/webhooks
│   │
│   ├── observability/
│   │   ├── logging.py          # structlog config (JSON or console)
│   │   └── metrics.py          # Prometheus counters, histograms, gauges (incl. MQTT metrics)
│   │
│   └── tools/                  # Dev/test utilities (not part of the runtime service)
│       ├── __init__.py
│       ├── __main__.py         # python -m rfid_middleware.tools entry point
│       ├── simulator.py        # TagSimulatorConfig, TagPopulation, TagReadSimulator
│       └── cli.py              # argparse CLI → rfid-simulate script
│
├── alembic/
│   ├── env.py                  # Async migration environment (asyncpg)
│   ├── script.py.mako          # Migration template
│   └── versions/
│       ├── 3e8a7f2d91c0_create_item_master_table.py       # Migration 1: item_master table
│       ├── a4b8c2d1f9e3_create_tag_read_records_table.py  # Migration 2: tag_read_records hypertable
│       └── b5c6d7e8f9a0_create_zone_events_table.py       # Migration 3: zone_events hypertable
│
└── tests/
    ├── conftest.py                     # Fixtures: app, async client; CollectingStage helper
    ├── helpers.py                      # make_event() factory — shared across unit test files
    ├── test_health.py                  # Smoke tests for /health and /ready (no-lifespan baseline)
    ├── test_ingest_models.py           # 33 tests for ImpinjTagReadPayload / ImpinjTagReadBatch
    ├── test_mqtt_subscriber.py         # 25 tests for MqttSubscriber._handle_message
    ├── test_lifecycle.py               # 4 tests for app startup/shutdown lifecycle
    ├── test_simulator.py               # 30 tests for TagPopulation, payload format, rate calculation
    ├── test_filtering.py               # 65 unit tests for FilteringStage and all rule types
    ├── test_enrichment.py              # 46 unit tests for EnrichmentStage (mock repository, no DB)
    ├── test_item_master_repo.py        # Integration tests for ItemMasterRepository (require DB)
    ├── test_item_master_api.py         # Integration tests for /api/v1/items endpoints (require DB)
    ├── test_integration_ingest.py      # 5 end-to-end ingest tests (marked integration, require Mosquitto)
    ├── test_integration_filtering.py   # 3 end-to-end filter tests (marked integration, require Mosquitto)
    ├── test_integration_enrichment.py  # End-to-end enrichment tests (marked integration, require DB only)
    ├── test_db_writer.py               # 24 unit tests for DatabaseWriterStage (flush triggers, conversion, backpressure, retry, drain, stats, Prometheus)
    ├── test_wal.py                     # 21 unit tests for WriteAheadLog (write/complete cycle, pending, replay, corrupt-file handling)
    ├── test_retention.py               # 17 unit tests for RetentionManager (retention cycle, disabled mode, startup flag, background loop)
    ├── test_tag_reads_repo.py          # 30 integration tests for TagReadRepository (require DB)
    ├── test_integration_db_writer.py   # 9 integration tests: full pipeline → tag_read_records (require DB)
    └── benchmarks/
        ├── __init__.py
        ├── bench_dedup.py              # Throughput + memory benchmarks for DeduplicationStage
        ├── bench_filtering.py          # Throughput benchmarks for FilteringStage (4 scenarios)
        └── bench_enrichment.py         # Cache lookup throughput + refresh-time benchmarks for EnrichmentStage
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
                                                         (dedup → filter → enrich → aggregation → db_writer)
                                                                |
                                                         [TimescaleDB :5432]
                                                                |
                                                         [FastAPI :8000] --> consumers / UI
```

## Key Patterns

- **Config:** All settings in `config/default.yaml`, loaded via `AppSettings.from_yaml()` with env var overrides
- **Pipeline:** Chain-of-responsibility — implement `PipelineStage` ABC, register in YAML config. `PipelineEngine.from_config(settings.pipeline)` builds the chain from config at startup. `PipelineStage.process(events: list[TagReadEvent]) -> list[TagReadEvent]` is the batch interface (not per-event); stages filter by returning a shorter list.
- **Pipeline stage registry (`pipeline/engine.py`):** `STAGE_BUILDERS` dict maps type string → `factory(config_dict) → PipelineStage`. Add new stage types by adding an entry. `PipelineStageConfig` has a `type` field (falls back to `name` if omitted) used to look up the builder. Unknown types are warned and skipped. **Stages with runtime dependencies** (e.g., a repository) cannot use a module-level builder — register a closure into `STAGE_BUILDERS` in `main.py` before calling `from_config()` so the dependency is captured via closure and YAML ordering is still respected. **`PipelineEngine.get_stage(stage_type: type[T]) -> T | None`** — generic method to retrieve a running stage instance by its class; used by API route handlers to access `AggregationStage` and `EnrichmentStage` in-memory state. Returns `None` if that stage type is not in the pipeline; route handlers raise HTTP 503 in that case. **`get_stage_by_name(name: str) -> PipelineStage | None`** — looks up a stage by its configured YAML `name`; used by the enable/disable endpoints. **`get_stages_info() -> list[dict]`** — returns introspection metadata for all stages: `name`, `type`, `enabled`, `config` (Pydantic model dumped to dict via `config` or `_config` attr), `stats` (from `get_stats()` if available).
- **Pipeline lifecycle:** `PipelineEngine.start()` / `stop()` call `start()`/`stop()` on any stage that implements those methods. Stages use them for background tasks (e.g., prune loops). The engine's `start()` is called in the app lifespan before `MqttSubscriber.start()`; `stop()` is called after `MqttSubscriber.stop()` and before `close_engine()`.
- **Database:** Async SQLAlchemy with `async_sessionmaker`, TimescaleDB hypertables for tag reads
- **Logging:** structlog with `stdlib.LoggerFactory()` — use `structlog.get_logger(__name__)`
- **API:** FastAPI app factory in `api/app.py` — accepts optional `lifespan` parameter passed straight to `FastAPI(lifespan=...)`. Routes in `api/routes/`.
- **App lifespan (`main.py`):** Single `@asynccontextmanager async def lifespan(app)` owns all startup/shutdown. Startup order: logging → database engine → create `SubscriptionManager` (store on `app.state`) → create `WebhookManager`, `await webhook_manager.start()` (store on `app.state`) → `subscription_manager.set_webhook_manager(webhook_manager)` → create `ItemMasterRepository` + `TagReadRepository` + `ZoneEventRepository` → `RetentionManager.start()` → register `_build_enrichment`, `_build_aggregation`, `_build_db_writer` closures (aggregation closure captures `zone_event_repo`, `subscription_manager`, `webhook_manager`; db_writer closure captures `tag_read_repo`, `subscription_manager`) → `PipelineEngine.from_config()` → `pipeline.start()` → `MqttSubscriber` → store `app.state.settings`, `app.state.retention_manager`, `app.state.start_time`. Shutdown order: subscriber → `RetentionManager.stop()` → `pipeline.stop()` (db_writer drains its buffer here) → `webhook_manager.stop()` → database engine. **The db_writer buffer drain happens inside `pipeline.stop()` so the DB engine must still be open — never dispose the DB engine before calling `pipeline.stop()`**. Subscriber failure and retention manager failure during startup are non-fatal (logged, app still starts); database failure is fatal (propagates). Pass it in via `create_app(lifespan=lifespan)`.
- **app.state:** `app.state.pipeline` — the `PipelineEngine` instance. `app.state.mqtt_subscriber` — the `MqttSubscriber` instance (or `None` if startup failed). `app.state.subscription_manager` — the `SubscriptionManager` instance (always set, no failure path). `app.state.webhook_manager` — the `WebhookManager` instance (always set, started before the pipeline). `app.state.settings` — the loaded `AppSettings` instance (used by system and readers routes). `app.state.retention_manager` — the `RetentionManager` instance (used by `POST /api/v1/system/retention/run`). `app.state.start_time` — `time.time()` recorded at end of startup (used for uptime calculation in `/status`). Note: `app.state.tag_state_store` is **not** used — the aggregation stage is accessed via `engine.get_stage(AggregationStage)` from route handlers. All endpoints read state via `getattr(request.app.state, key, None)` to avoid `AttributeError` during startup.
- **Health endpoints:**
  - `GET /health` → `{"status": "healthy", "mqtt_connected": bool, "version": str}` — always HTTP 200.
  - `GET /ready` → `{"status": "ready"|"not_ready", "checks": {"database": "ok"|"unavailable", "mqtt": "ok"|"unavailable"}}` — HTTP 200 when both up, HTTP 503 otherwise. DB check executes `SELECT 1`; MQTT check reads `subscriber.is_connected`.
- **Ingest models:** `ingest/models.py` owns the external contract (R700 camelCase JSON → `ImpinjTagReadPayload`). Convert to the internal contract via `.to_tag_read_event()`. Never construct `TagReadEvent` directly from raw MQTT payloads.
- **Batch coercion:** `ImpinjTagReadBatch` accepts three input shapes via `@model_validator(mode="before")`: canonical `{"reads": [...]}`, a bare list, or a single read dict auto-wrapped to a one-element batch. An empty list raises `ValidationError` (`reads` has `Field(min_length=1)`).
- **MQTT subscriber lifecycle:** `MqttSubscriber(settings, pipeline)` — call `await start()` to launch the background task, `await stop()` to cancel it. The `_subscribe_loop` reconnects automatically on `MqttError` or unexpected exceptions; `CancelledError` is re-raised to cleanly exit the task. Check `subscriber.is_connected` for health status.
- **MQTT topic convention:** `impinj/{reader_name}/tag_read` — reader name is extracted from topic index 1, used for Prometheus label `reader_name`. Messages with any other topic shape are silently skipped (warning logged). Subscribe with `impinj/+/tag_read` (single-level wildcard).
- **Prometheus MQTT metrics:** `mqtt_messages_received_total[reader_name]`, `tag_reads_ingested_total[reader_name]`, `mqtt_parse_errors_total`, `mqtt_connected` (Gauge). All defined in `observability/metrics.py`.
- **Deduplication stage (`pipeline/stages/dedup.py`):** `DeduplicationStage` suppresses repeated reads within a sliding time window using a `dict[str, float]` mapping dedup key → `time.monotonic()` timestamp. Key design points:
  - `DedupConfig`: `window_seconds` (default 5.0), `prune_interval_seconds` (default 30.0), `max_keys` (default `None` = unlimited), `key_fields` (default `["epc", "antenna_port", "reader_name"]`).
  - Dedup key: `"|".join(str(getattr(event, f)) for f in key_fields)` — e.g. `"E28012|1|reader-dock-1"`.
  - Uses `time.monotonic()` once per batch (not per event) to avoid clock adjustment issues.
  - LRU eviction when `max_keys` exceeded: evicts the entry with the minimum `last_seen` value (`min(_state, key=lambda k: _state[k])`).
  - `_prune_loop()` background task removes entries where `now - last_seen >= window_seconds` every `prune_interval_seconds`.
  - `DedupStats` dataclass tracks `received`, `passed`, `suppressed`; `get_stats()` returns `dataclasses.asdict(_stats)`.
  - Prometheus dedup metrics: `dedup_reads_received_total`, `dedup_reads_passed_total`, `dedup_reads_suppressed_total`, `dedup_active_keys` (Gauge), `dedup_prune_cycles_total`.
- **Tag read simulator (`tools/simulator.py`):** Dev tool that publishes realistic R700-format payloads to Mosquitto without physical readers. Three classes: `TagSimulatorConfig` (Pydantic settings), `TagPopulation` (pre-generates unique EPC/TID pairs using `secrets.token_hex`), `TagReadSimulator` (async publish loop with rate control). Rate control formula: `delay = (num_readers × batch_size) / reads_per_second`. EPCs are 24-char hex with configurable prefix (default `E280`); TIDs use Monza R6-P prefix `E2821035`. FCC UHF frequencies: 902.75–927.25 MHz in 0.5 MHz steps (50 channels). `_build_single_payload(tag, reader_name)` is the testable payload factory — output is validated by `ImpinjTagReadPayload`. `start()`/`stop()` follow the same background-task pattern as `MqttSubscriber`.
- **Simulator CLI:** `python -m rfid_middleware.tools.cli` (or `python -m rfid_middleware.tools`). Flags: `--broker-host`, `--broker-port`, `--readers`, `--num-tags`, `--rate`, `--batch-size`, `--duration` (0 or omitted = infinite). PowerShell wrapper: `.\scripts\simulate.ps1`. Installed script: `rfid-simulate` (from `[project.scripts]` in `pyproject.toml`).
- **Test helpers (`tests/conftest.py`):** `CollectingStage(PipelineStage)` — test-only pipeline stage that appends every `TagReadEvent` to `self.events` and passes them through. Use it as the sole stage in a `PipelineEngine` during integration tests to capture what the pipeline receives.
- **Integration tests:** `tests/test_integration_ingest.py` — 5 tests marked `@pytest.mark.integration`. Auto-skipped when Mosquitto isn't reachable (socket check at module load). Run with `pytest -m integration` (requires `.\scripts\start.ps1` first). Cover: single read, multi-reader routing, simulator-payload contract, 100-message burst, interleaved valid/invalid.
- **Test runner script:** `.\scripts\test.ps1` — wraps pytest with switches: `-Integration` (integration only), `-All` (no marker filter), `-Coverage` (adds `--cov=rfid_middleware --cov-report=html`). Default (no flags) runs unit tests only.
- **pytest marker config:** `pyproject.toml` registers the `integration` marker and sets `addopts = "-m 'not integration'"` so `pytest` with no arguments only runs unit tests. Integration tests always require an explicit `-m integration`.
- **Dedup benchmark (`tests/benchmarks/bench_dedup.py`):** Standalone async script — not a pytest test. Run with `python -m tests.benchmarks.bench_dedup` from the project root. Three benchmarks: (1) 10,000 unique events in one batch, target >100k events/sec; (2) 100 unique events × 100 cycles (duplicate-heavy), same target; (3) 100,000 unique keys loaded into `_state`, reports `len(_state)`, shallow `sys.getsizeof` of the dict, and a total estimate (adds key string + float sizes per entry). Each benchmark creates a fresh `DeduplicationStage(DedupConfig())` so state does not leak between runs. Includes a `sys.path` insert so the package is importable without `pip install -e .`.
- **Filtering benchmark (`tests/benchmarks/bench_filtering.py`):** Standalone async script. Run with `python -m tests.benchmarks.bench_filtering` from the project root. Pre-generates 10,000 `TagReadEvent` objects with exactly 50% E280/F100 EPCs, RSSI uniformly distributed in [-80, -20] dBm, random antenna ports 1–4, and random reader names from a pool of 5. Four benchmarks, each using a fresh `FilteringStage`: (1) single `RssiThresholdRule` (min=-50, ~50% pass) — establishes the numeric-comparison baseline; (2) single `EpcPatternRule` (^E280, exactly 50% pass) — quantifies regex overhead vs numeric comparison; (3) 4-rule AND with lenient first rule (RSSI>=-75, ~91.7% pass) — near-worst-case where almost all events must evaluate all 4 rules including the EPC regex; (4) same 4-rule AND with strict first rule (RSSI>=-26, ~10% pass) — demonstrates short-circuit benefit, with ~90% of events skipping the EPC regex. Output is a 4-column table (Benchmark, Events/sec, Pass rate, Elapsed) plus an analysis section showing regex vs numeric overhead ratio and short-circuit speedup ratio. Includes a tip recommending users order their most selective rule first in AND mode. **Gotcha:** do not use `f"...".rjust(n)` as the last item in an implicit f-string concatenation block — Python concatenates all adjacent string literals first, making `.rjust()` a no-op on the full string. Use `elapsed_str = f"..."; f"{elapsed_str:>{n}}"` instead.
- **Enrichment benchmark (`tests/benchmarks/bench_enrichment.py`):** Standalone async script. Run with `python -m tests.benchmarks.bench_enrichment` from the project root. Pre-generates 8,000 hit events (EPCs in cache) and 2,000 miss events (unknown EPCs); pre-populates a 10,000-entry mock cache directly via `stage._cache` (bypasses the repository, pure dict-lookup cost). Four benchmarks: (1) cache hits only — 8,000 events all resolved from cache, measures the hot path (dict.get + attribute assignment); (2) cache misses only — 2,000 events all unknown in pass mode, slightly cheaper since no `EnrichmentData` is attached; (3) mixed workload — all 10,000 events (80/20 split), reports events/sec + enrichment/miss breakdown; (4) cache refresh time — calls `_refresh_cache()` with mocked repositories of 10k, 50k, 100k `ItemMaster` instances, reports milliseconds and items/sec. Repository mock returns pre-built `ItemMaster` dicts (construction time excluded from timing); measured cost is the dict comprehension + `_item_to_enrichment()` per row. **Cache seeding pattern:** create stage with `preload_on_start=False` and `AsyncMock` repo, then write directly to `stage._cache` and `stage._cache_size` — no `start()` needed. **Windows console note:** avoid Unicode characters (`→`, `—`) in `print()` calls — Git Bash uses cp1252 which rejects them; use `=>` and `-` instead.
- **Filtering stage (`pipeline/stages/filtering.py`):** `FilteringStage` evaluates each event against a list of `FilterRule` instances and discards non-matching events. Key design points:
  - Five rule types, each a Pydantic model with a `type` literal field and an `evaluate(event) -> bool` method:
    - `EpcPatternRule`: regex match on `event.epc`; validates pattern at construction, compiles to `re.Pattern` in `model_post_init` stored as `PrivateAttr`. Matching is **case-sensitive** by default; use inline `(?i)` flag for case-insensitive matching.
    - `RssiThresholdRule`: `min_rssi` / `max_rssi` bounds on `event.rssi`; `model_validator(mode="after")` rejects if both are `None`. Both boundaries are **inclusive**.
    - `AntennaPortRule`: `event.antenna_port` membership in a `frozenset` (O(1)); `ports` list converted in `model_post_init`. **Empty `ports` list raises `ValidationError`** at construction.
    - `ReaderNameRule`: `event.reader_name` membership in a `frozenset`; `readers` list converted in `model_post_init`. **Empty `readers` list raises `ValidationError`** at construction.
    - `TimeWindowRule`: hour-of-day window using `zoneinfo.ZoneInfo`; handles overnight windows where `start_hour > end_hour`. Treats naive `timestamp` as UTC before converting. Both `start_hour` and `end_hour` are **inclusive**.
  - `FilterRule` is a Pydantic discriminated union (`Discriminator("type")` + `Tag(...)`) — YAML can specify `type: epc_pattern` etc. to select the rule.
  - `FilterConfig`: `rules: list[FilterRule]`, `logic: Literal["AND", "OR"]` (default `"AND"`), `enabled: bool` (default `True`).
  - AND logic: short-circuits on first `False` rule; records that rule's `name` as the rejection cause in `FilterStats.filtered_by_rule`.
  - OR logic: short-circuits on first `True` rule; when all fail, records `"_or_no_match"` in `filtered_by_rule`.
  - Empty `rules` list: **all events pass** regardless of AND or OR logic (permissive default).
  - `FilterStats` dataclass: `received`, `passed`, `filtered`, `filtered_by_rule: dict[str, int]`; `get_stats()` returns `dataclasses.asdict(_stats)`.
  - Prometheus filter metrics: `filter_reads_received_total`, `filter_reads_passed_total`, `filter_reads_filtered_total[rule_name]` (labeled by rejecting rule name).
  - Registered as `"filter"` in `STAGE_BUILDERS`; stage `name` field on each rule defaults to its `type` string if not set in config.
- **Test helpers (`tests/helpers.py`):** `make_event(**kwargs) -> TagReadEvent` — keyword-only factory with sensible defaults (`epc="E28011700000021519A04BC8"`, `rssi=-50.0`, `antenna_port=1`, `reader_name="test-reader"`). Import from both unit and integration test files. Default EPC starts with `E280` so include-mode EPC pattern tests work without specifying a custom value.
- **Filtering tests (`tests/test_filtering.py`):** 65 unit tests covering all 5 rule types, AND/OR combined logic, short-circuit behaviour (using `_SpyRule` injected into `stage.config.rules` post-construction), enabled/disabled flag, `get_stats()` accuracy, and Prometheus counter increments. Use `REGISTRY.get_sample_value(name, labels)` to read counter values in tests (returns `None` if unobserved → coerce with `or 0.0`).
- **Filtering integration tests (`tests/test_integration_filtering.py`):** 3 tests marked `@pytest.mark.integration`. Test 1: simulator with `rssi_range=(-65, -25)` through dedup→RSSI-filter→collecting — asserts all collected events have `rssi >= -50`. Test 2 (parametrised × 2): EPC prefix filter `^E280` passes all simulator events; `^F100` drops all.
- **Short-circuit testing pattern:** Create a `_SpyRule` (plain class with `name`, `call_count`, `evaluate()`) and assign it to `stage.config.rules` after constructing the stage. Pydantic v2 does not validate on direct attribute assignment (`validate_assignment=False` by default), so non-FilterRule objects can be injected this way. Add `# type: ignore[assignment]` to silence mypy on that line.
- **TagReadRecord model (`database/models.py`):** Time-series table for processed tag read events, stored in TimescaleDB as a hypertable. Key design points:
  - `id` — `sqlalchemy.Uuid` PK with `server_default=text("gen_random_uuid()")`.
  - `read_timestamp` — `DateTime(timezone=True)`, not nullable — reader-reported event time; the primary hypertable dimension (1-hour chunks set in migration `a4b8c2d1f9e3`).
  - `zone` — nullable `String(128)`; populated by the aggregation stage when a zone mapping is available; `index=True`.
  - `sku`, `product_name`, `category` — denormalised from `EnrichmentData` for fast history queries without joins into `item_master`.
  - `enrichment_data` — JSONB nullable; full `EnrichmentData` serialised via `model_dump()` for detailed queries.
  - `pipeline_timestamp` — `server_default=func.now()` — when the middleware processed the read; useful for pipeline latency monitoring.
  - `__table_args__`: composite `Index("ix_tag_read_records_epc_read_timestamp", "epc", "read_timestamp")` for tag history queries; explicit `Index("ix_tag_read_records_read_timestamp", "read_timestamp")` on the hypertable dimension. Single-column indexes on `epc`, `reader_name`, `zone` via `index=True` on each column.
- **TagReadRepository (`database/repositories/tag_reads.py`):** High-throughput async repository for tag_read_records. Constructor takes `async_sessionmaker`. Uses `structlog.get_logger(__name__)`.
  - `bulk_insert(records)` — core write path; uses `pg_insert(TagReadRecord.__table__).values([...])` (SQLAlchemy Core, not per-row ORM add) for maximum throughput. Catches `SQLAlchemyError` → logs + raises `WriteError`. Returns `len(records)`.
  - `insert_single(record)` — ORM add + refresh; returns the `TagReadRecord` with server-generated fields populated. Useful for testing and low-volume paths.
  - `query_by_epc(epc, since, until, limit)` — uses composite `(epc, read_timestamp)` index; returns newest-first.
  - `query_by_zone(zone, since, until, limit)` — filters by zone, newest-first.
  - `query_recent(limit, since)` — defaults `since` to `datetime.now(UTC) - timedelta(hours=1)` when not provided.
  - `count(since)` — total row count, optionally since a timestamp.
  - `count_by_zone(since)` — `{zone_name: count}` dict; excludes null zones.
  - `get_distinct_epcs(since)` — list of unique EPCs seen in the time window.
  - `query_filtered(*, epc, zone, reader_name, antenna_port, min_rssi, max_rssi, sku, category, since, until, sort_by, sort_order, skip, limit, include_count) -> tuple[list[TagReadRecord], int]` — general-purpose filtered query. Builds a `conditions` list once and applies it to both the SELECT and COUNT queries in the same session. Sort map: `"timestamp"` / `"read_timestamp"` → `read_timestamp` (default); also supports `"epc"`, `"rssi"`, `"reader_name"`, `"antenna_port"`, `"pipeline_timestamp"`. When `include_count=False`, skips COUNT and returns total=-1.
  - `query_latest_per_epc(*, zone, since, skip, limit, include_count) -> tuple[list[TagReadRecord], int]` — PostgreSQL `DISTINCT ON (epc)` with `ORDER BY epc ASC, read_timestamp DESC`; gives the most-recent read per tag. Count uses `func.count(TagReadRecord.epc.distinct())`. *since* defaults to 1 hour ago.
  - `delete_older_than(cutoff)` — counts rows before cutoff (approximate), then calls `SELECT drop_chunks('tag_read_records', older_than => :cutoff::timestamptz)` which is orders of magnitude faster than row-by-row DELETE. Returns the approximate pre-drop count. Logs `tag_read_chunks_dropped`.
- **ItemMaster model (`database/models.py`):** Reference data table linking EPC codes to business context. Key design points:
  - `id` — `sqlalchemy.Uuid` PK with `server_default=text("gen_random_uuid()")`. Python type: `uuid.UUID`.
  - `metadata_` — Python attribute name; DB column name is `"metadata"` via `mapped_column("metadata", JSONB, ...)`. Avoids shadowing `Base.metadata`. Access ORM instances via `item.metadata_`; Pydantic response schema exposes it as `metadata` via `Field(alias="metadata_")`.
  - `updated_at` — `onupdate=func.now()` is Python-side (fires on ORM UPDATE, not a DB trigger).
  - `epc` has `unique=True` and `index=True` (unique constraint + index). `sku` and `category` have `index=True` only.
  - `is_active` — soft-delete flag; `server_default=text("true")`.
- **Database schemas (`database/schemas.py`):** Pydantic v2 schemas for the database layer.
  - `ItemMasterCreate` — EPC validator (strip/upper/hex check, same pattern as `ImpinjTagReadPayload`). `metadata` field is `dict[str, Any]` with `default_factory=dict`.
  - `ItemMasterUpdate` — all fields optional (`str | None = None`); use `model_dump(exclude_unset=True)` to distinguish "not provided" from "explicitly set to null". Supports PATCH semantics for clearing fields.
  - `ItemMasterResponse` — ORM mode (`from_attributes=True`, `populate_by_name=True`); `metadata` exposed via `Field(alias="metadata_")` so callers see `metadata` not `metadata_`.
  - `ItemMasterBulkImport` — wraps `list[ItemMasterCreate]` for CSV/bulk import endpoints.
  - `TagReadCreate` — all `TagReadRecord` columns except server-generated fields (`id`, `pipeline_timestamp`, `created_at`). `@staticmethod from_tag_read_event(event: TagReadEvent) -> TagReadCreate` converts a pipeline event: extracts `sku`, `product_name`, `category` from `event.enrichment` and serialises the full `EnrichmentData` to `enrichment_data` (`model_dump()`); zone is read directly from `event.zone` (a declared field since `TagReadEvent` now has `zone: str | None = None`). `TagReadEvent` is imported under `TYPE_CHECKING` only to avoid a runtime cross-layer dependency.
  - `ZoneEventCreate` — all `zone_events` columns except server-generated fields (`id`, `created_at`). Fields: `event_type` (str), `epc`, `zone`, `from_zone`, `to_zone` (all `str | None`), `dwell_seconds` (float | None), `read_count` (int | None), `rssi` (float | None), `reader_name` (str | None), `antenna_port` (int | None), `enrichment_data` (dict | None), `timestamp` (datetime). Used by `ZoneEventRepository.bulk_insert_raw()` which accepts raw dicts directly (no schema construction by the stage).
- **Database exceptions (`database/exceptions.py`):** `DuplicateEpcError(Exception)` — carries `.epc`; raised by `ItemMasterRepository.create()` when `IntegrityError` is caught on insert. `WriteError(Exception)` — carries `.original` (the `SQLAlchemyError`) and `.record_count`; raised by `TagReadRepository.bulk_insert()` so the caller can implement retry or dead-letter logic.
- **ItemMasterRepository (`database/repositories/item_master.py`):** Async repository for item_master CRUD and bulk operations. Constructor takes `async_sessionmaker`. Each method acquires its own session via `async with self._session_factory() as session:` and commits within the method.
  - `get_by_epc(epc)` — single lookup, returns `ItemMaster | None`.
  - `get_all_active()` — `WHERE is_active = TRUE`.
  - `get_all_as_dict()` — returns `dict[str, ItemMaster]` keyed by EPC; convenience method for enrichment cache loading.
  - `create(item)` — inserts via ORM; renames schema `metadata` → ORM `metadata_`; catches `IntegrityError` → `DuplicateEpcError`.
  - `update(epc, updates)` — partial update via `model_dump(exclude_unset=True)`; renames `metadata` → `metadata_` before `setattr`.
  - `delete(epc)` — soft-delete (`is_active = False`), returns `bool` (found/not found).
  - `bulk_upsert(items)` — uses `pg_insert(ItemMaster.__table__).on_conflict_do_update(index_elements=["epc"])`. Uses `__table__` (not the ORM class) so dict keys are DB column names; `metadata` key matches the DB column directly. Excludes `id`, `epc`, `created_at` from the `DO UPDATE SET`. Returns `rowcount`.
  - `count()` — count of active rows.
  - `list_filtered(skip, limit, category, sku, search)` — paginated query, all filters optional; `search` uses `ilike` across `epc`, `sku`, `product_name`.
  - `count_filtered(category, sku, search)` — matching count for pagination totals (same filter logic as `list_filtered`).
  - `get_stats()` — returns `{"total_active": int, "total_inactive": int, "categories": list[str]}`; categories are distinct non-null values from active rows, sorted alphabetically.
- **Item master API (`api/routes/item_master.py`):** `APIRouter(prefix="/api/v1/items", tags=["item-master"])`. Route ordering is critical — static paths (`/stats`, `/bulk`, `/import-csv`) are declared **before** `/{epc}` to prevent FastAPI from matching those literal strings as EPC values.
  - `POST /api/v1/items` → 201 `ItemMasterResponse`; 409 on duplicate EPC.
  - `GET /api/v1/items` → `{"items": list, "total": int, "skip": int, "limit": int}`; query params: `skip` (≥0), `limit` (1–500, default 50), `category`, `sku`, `search`. List and count queries run concurrently via `asyncio.gather`.
  - `GET /api/v1/items/stats` → `{"total_active": int, "total_inactive": int, "categories": list[str]}`.
  - `POST /api/v1/items/bulk` — `ItemMasterBulkImport` body → `{"upserted": int}`.
  - `POST /api/v1/items/import-csv` — multipart `UploadFile`; stream-parsed with `io.TextIOWrapper(file.file) + csv.DictReader` (never loads full file); required column `epc`, optional known columns, extra columns → `metadata` dict; returns `{"imported": int, "errors": int, "error_details": [{"row", "epc", "error"}]}`. `TextIOWrapper.detach()` called in `finally` to avoid double-closing the upload stream.
  - `GET /api/v1/items/{epc}` → `ItemMasterResponse`; 404 if missing. EPC normalised to upper-case before lookup.
  - `PATCH /api/v1/items/{epc}` → updated `ItemMasterResponse`; 404 if missing.
  - `DELETE /api/v1/items/{epc}` → 204 No Content; 404 if missing. Soft-delete only. Uses `response_class=Response` and returns `Response(status_code=204)` — newer FastAPI rejects `-> None` returns on 204 routes.
- **API dependency injection (`api/dependencies.py`):** Contains all reusable FastAPI `Depends`-compatible classes and functions.
  - `get_session_factory(request)` wraps module-level `database.session.get_session_factory()`; `get_item_master_repo(session_factory=Depends(...))` constructs and returns `ItemMasterRepository`; `get_tag_read_repo(session_factory=Depends(...))` constructs and returns `TagReadRepository`; `get_zone_event_repo(session_factory=Depends(...))` constructs and returns `ZoneEventRepository`.
  - `PaginationParams` — `skip` (≥0, default 0) and `limit` (1–500, default 50) query params.
  - `TimeRangeParams` — `since` / `until` optional ISO 8601 datetimes; raises HTTP 400 if `since >= until`.
  - `SortParams` — `sort_by` (default `"timestamp"`) and `sort_order` `Literal["asc", "desc"]` (default `"desc"`).
  - `get_pipeline_engine(request)` — reads `app.state.pipeline`, raises 503 if absent.
  - `get_mqtt_subscriber(request)` — reads `app.state.mqtt_subscriber`, raises 503 if absent.
  - `get_tag_state_store(request)` — reads `app.state.tag_state_store`, raises 503 if absent; typed `Any` until the aggregation module defines the concrete type.
  - `get_retention_manager(request)` — reads `app.state.retention_manager`, raises 503 if absent.
  - `get_subscription_manager(request)` — reads `app.state.subscription_manager`, raises 503 if absent; returns `Any` to avoid a runtime import of `SubscriptionManager` in the dependency layer (avoids pipeline→api circular import at runtime).
  - `get_webhook_manager(request)` — reads `app.state.webhook_manager`, raises 503 if absent; returns `Any` for the same circular-import reason.
  - All `app.state` accessors use `getattr(request.app.state, key, None)` pattern to avoid `AttributeError` during startup.
- **API shared schemas (`api/schemas.py`):** Pydantic v2 response models shared across route modules.
  - `PaginatedResponse[T]` — generic envelope: `items: list[T]`, `total`, `skip`, `limit`, `has_more`.
  - `TagReadResponse` — ORM-mapped (`from_attributes=True`) view of a `tag_read_records` row; includes `id`, `epc`, `tid`, `reader_name`, `antenna_port`, `rssi`, `phase_angle`, `frequency`, `read_timestamp`, `zone`, `sku`, `product_name`, `category`, `enrichment_data`, `pipeline_timestamp`.
  - `ZoneEventResponse` — ORM-mapped (`from_attributes=True`) zone transition/dwell event; includes `id`, `event_type`, `epc`, `zone`, `from_zone`, `to_zone`, `dwell_seconds`, `read_count`, `rssi`, `reader_name`, `antenna_port`, `enrichment_data`, `timestamp`. Populated by the `ZoneEventRepository` queries.
  - `TagPresenceResponse` — live tag-in-zone snapshot from `TagStateStore`: `epc`, `zone`, `entered_at`, `last_seen_at`, `dwell_seconds`, `read_count`, `last_rssi`, `sku`, `product_name`.
  - `ZoneStatusResponse` — zone occupancy: `zone`, `zone_type`, `description`, `active_tag_count`, `tags: list[TagPresenceResponse] | None` (omitted on list views, included on detail `GET /api/v1/zones/{zone_name}`).
  - `TagTrackResponse` — full EPC context: `current_zone`, `current_dwell_seconds`, `enrichment: EnrichmentData | None`, `recent_reads: list[TagReadResponse]`, `zone_history: list[ZoneEventResponse]`.
  - `HourlyEntryCount` — `hour: int` (0–23 UTC), `count: int`; used in `ZoneAnalyticsResponse.entries_by_hour`.
  - `ZoneAnalyticsResponse` — aggregated zone metrics: `zone`, `period`, `since`, `until`, `total_entries`, `total_exits`, `unique_tags`, `avg/min/max_dwell_seconds`, `p50/p90/p99_dwell_seconds`, `entries_by_hour`, `peak_occupancy`, `avg_occupancy`.
  - `PipelineStatsResponse` — per-stage stats: `stage_name`, `stats: dict[str, Any]`.
  - `SystemStatusResponse` — system health: `status` (`"healthy"|"degraded"|"unhealthy"`), `uptime_seconds`, `mqtt_connected`, `database_connected`, `pipeline_stages`, `buffer_utilization`, `active_tags`, `tags_per_second`, `version`.
  - `ErrorResponse` — standard error body: `detail`, `error_code: str | None`.
  - Imports `EnrichmentData` directly from `pipeline/base.py` (no circular risk — pipeline layer does not import from api).
- **Alembic migrations:** `alembic/env.py` imports `Base` from `database/models.py`; adding a model class there is sufficient — no env.py changes needed. Apply with `alembic upgrade head`. Use `sa.Uuid()` and `postgresql.JSONB()` in migration files — import `from sqlalchemy.dialects import postgresql`.
  - Migration `3e8a7f2d91c0` (`down_revision=None`): creates `item_master` with unique index on `epc` (`ix_item_master_epc`), and indexes on `sku` and `category`.
  - Migration `a4b8c2d1f9e3` (`down_revision="3e8a7f2d91c0"`): creates `tag_read_records` with all columns, then converts it to a TimescaleDB hypertable via `SELECT create_hypertable('tag_read_records', 'read_timestamp', if_not_exists => TRUE)` and sets `SELECT set_chunk_time_interval('tag_read_records', INTERVAL '1 hour')`. Creates five indexes: `ix_tag_read_records_epc`, `ix_tag_read_records_reader_name`, `ix_tag_read_records_zone`, `ix_tag_read_records_read_timestamp` (explicit — TimescaleDB also maintains one internally), and composite `ix_tag_read_records_epc_read_timestamp`. `downgrade()` drops indexes then the table (which also removes the hypertable and all its chunks).
  - Migration `b5c6d7e8f9a0` (`down_revision="a4b8c2d1f9e3"`): creates `zone_events` table with all columns (UUID PK, `event_type`, `epc`, `zone`, `from_zone`, `to_zone`, `dwell_seconds`, `read_count`, `rssi`, `reader_name`, `antenna_port`, `enrichment_data` JSONB, `timestamp`, `created_at`). Converts to TimescaleDB hypertable on `timestamp` with 1-hour chunks. Creates five indexes: `ix_zone_events_epc`, `ix_zone_events_zone`, `ix_zone_events_event_type`, composite `ix_zone_events_epc_timestamp`, and `ix_zone_events_timestamp`. `downgrade()` drops indexes then the table.
- **EnrichmentData model (`pipeline/base.py`):** Defined alongside `TagReadEvent` (not in `enrichment.py`) to avoid circular imports. Fields: `sku`, `product_name`, `category`, `description`, `location`, `owner` (all `str | None`), `metadata: dict[str, Any]`, `matched: bool = True`. `TagReadEvent` has `enrichment: EnrichmentData | None = None` and `zone: str | None = None` — both start as `None` and are populated in-place by the enrichment and aggregation stages respectively. Progressive-enrichment design chosen over a separate `EnrichedTagReadEvent` subclass to keep all stages sharing one event type.
- **Enrichment stage (`pipeline/stages/enrichment.py`):** `EnrichmentStage` maintains an in-memory `dict[str, EnrichmentData]` cache keyed by EPC, loaded from `ItemMasterRepository.get_all_as_dict()`. Key design points:
  - `EnrichmentConfig`: `cache_refresh_interval_seconds` (default 60.0), `unknown_epc_action: Literal["pass", "filter"]` (default `"pass"`), `preload_on_start: bool` (default `True`).
  - `start()`: if `preload_on_start`, awaits `_refresh_cache()` before starting the background `_refresh_loop()` task.
  - `_refresh_cache()`: fetches all active items via `get_all_as_dict()`, builds a new dict, replaces `self._cache` atomically (CPython GIL ensures dict assignment is atomic; the event loop never context-switches mid-assignment).
  - `_refresh_loop()`: sleeps `cache_refresh_interval_seconds`, then calls `_refresh_cache()`. On DB error: logs a warning and keeps the stale cache (does not crash). Handles `CancelledError` to exit cleanly.
  - `process()`: looks up `event.epc` in `_cache`. If found: sets `event.enrichment`, increments `enriched`. If not found + `"pass"`: sets `event.enrichment = None`, increments `not_found`, passes event through. If not found + `"filter"`: increments `filtered`, drops event (returns `None`).
  - `EnrichmentStats` dataclass: `received`, `enriched`, `not_found`, `filtered`; `get_stats()` returns `dataclasses.asdict(_stats)`.
  - Prometheus enrichment metrics: `enrichment_reads_received_total`, `enrichment_reads_enriched_total`, `enrichment_reads_not_found_total`, `enrichment_reads_filtered_total` (Counters); `enrichment_cache_size` (Gauge); `enrichment_cache_refresh_seconds` (Histogram).
  - **Not** registered in `STAGE_BUILDERS` at module level — needs `ItemMasterRepository` as a runtime dependency. Registered in `main.py` via closure: `pipeline_module.STAGE_BUILDERS["enrichment"] = lambda cfg: EnrichmentStage(config=EnrichmentConfig(**cfg), repository=item_master_repo)` before `from_config()` is called.
  - `_item_to_enrichment(item: ItemMaster) -> EnrichmentData`: static method; maps ORM `metadata_` → `EnrichmentData.metadata` (coerces `None` to `{}`).

- **DatabaseWriterStage (`pipeline/stages/db_writer.py`):** Terminal pipeline stage. `process()` always returns `[]` (empty list) — the engine breaks early and nothing flows downstream. Key design points:
  - `DbWriterConfig`: `batch_size` (100), `flush_interval_seconds` (2.0), `max_buffer_size` (10000), `retry_attempts` (3), `retry_delay_seconds` (1.0), `enable_wal` (False), `wal_directory` ("data/wal").
  - Optional `subscription_manager: SubscriptionManager | None = None` constructor param. When set, `process()` calls `subscription_manager.publish(event)` **before** converting to `TagReadCreate` and before `buffer.put()`, so live SSE clients see events even when the write buffer is temporarily full. Import under `TYPE_CHECKING` only to avoid a runtime pipeline→api layer dependency.
  - `_buffer: asyncio.Queue[TagReadCreate]` bounded by `max_buffer_size`. `process()` calls `TagReadCreate.from_tag_read_event(event)` for each event then `await self._buffer.put(record)` — blocks when queue is full (back-pressure). Back-pressure is logged once per `process()` call (not per event) to avoid flood.
  - `_flush_loop()` background task: `asyncio.wait_for(buffer.get(), timeout=flush_interval_seconds)` for the first event (time-based flush), then greedy `get_nowait()` drain for up to `batch_size - 1` more (size-based flush). `TimeoutError` → continue. `CancelledError` → re-raise.
  - `_write_batch()`: initial attempt, then up to `retry_attempts` retries with exponential backoff (`delay = retry_delay_seconds * 2**attempt` → 1 s, 2 s, 4 s for default). All retries exhausted → logs EPCs, increments `dropped` and `batches_failed`, increments `db_writer_dropped_total` and `db_writer_batches_total[status="failed"]`.
  - `stop()`: cancels flush task, then calls `_drain_buffer()` and writes remaining events in `batch_size` chunks before returning. **Must complete before `close_engine()` is called.**
  - `DbWriterStats` dataclass: `received`, `written`, `dropped`, `batches_written`, `batches_failed`, `retries`, `backpressure_events`. `get_stats()` → `dataclasses.asdict`. `get_buffer_usage()` → `{"size", "max_size", "utilization"}`.
  - Not in module-level `STAGE_BUILDERS` — registered in `main.py` as closure: `pipeline_module.STAGE_BUILDERS["db_writer"] = lambda cfg: DatabaseWriterStage(config=DbWriterConfig(**cfg), repository=tag_read_repo, subscription_manager=subscription_manager)` (before `from_config()`). The `subscription_manager` is captured via closure.
  - 10 Prometheus metrics: `db_writer_received_total`, `db_writer_written_total`, `db_writer_dropped_total`, `db_writer_batches_total[status]` (Counter), `db_writer_retries_total`, `db_writer_buffer_size` (Gauge), `db_writer_buffer_utilization` (Gauge), `db_writer_backpressure_total`, `db_writer_flush_duration_seconds` (Histogram, includes retry time), `db_writer_batch_size` (Histogram).
- **WriteAheadLog (`pipeline/stages/wal.py`):** Optional crash-recovery layer for `DatabaseWriterStage` (off by default). One JSON file per batch — `{batch_id}.wal.json` — written before the database insert and deleted on success. File I/O uses `asyncio.to_thread` to avoid blocking the event loop. Key methods: `write(batch_id, records)`, `mark_complete(batch_id)`, `get_pending()` (sorted glob for FIFO replay), `replay(repository)` (inserts via `bulk_insert`, deletes on success, leaves file on failure for manual recovery). `json.dumps(..., default=str)` handles datetime serialization; Pydantic coerces strings back on `TagReadCreate(**d)` deserialization. Enable with `enable_wal: true` + `wal_directory: "data/wal"` in YAML config.

- **ZoneMap and ZoneConfig (`pipeline/stages/aggregation/zones.py`):** Immutable zone-to-reader mapping built from YAML config.
  - `ZoneConfig` dataclass: `name`, `zone_type` (str, e.g. `"dock"`, `"floor"`), `description: str | None`, `readers: list[str]` (empty = match any reader), `antenna_ports: list[int]` (empty = match any port).
  - `ZoneMap.from_config(zones: list[dict])` — builds from config dicts; zones are evaluated in declaration order (first match wins).
  - `find_zone_for_reader(reader_name, antenna_port) -> str | None` — iterates zones; skips a zone if its `readers` list is non-empty and `reader_name` not in it, skips if `antenna_ports` non-empty and `antenna_port` not in it. First matching zone name is returned; `None` if no zone matches.
  - `get(zone_name) -> ZoneConfig | None`, `all_zones() -> list[ZoneConfig]`, `ZoneMap.empty()` class method.

- **TagStateStore and TagPresence (`pipeline/stages/aggregation/state.py`):** In-memory live tag tracking; single-threaded asyncio-safe (no locking needed).
  - `TagPresence` dataclass: `epc`, `zone`, `entered_at: datetime`, `last_seen_at: datetime`, `read_count: int`, `last_rssi: float`, `sku: str | None`, `product_name: str | None`, `enrichment: Any | None`. Computed property: `dwell_seconds` — `(now - entered_at).total_seconds()`.
  - `TagStateStore`: internal `_tags: dict[str, TagPresence]` keyed by EPC.
  - `update_or_create(epc, zone, timestamp, rssi, sku, product_name, enrichment) -> tuple[TagPresence, bool]` — if EPC exists in **same zone**: updates `last_seen_at`, `read_count`, `last_rssi`, returns `(presence, False)`. If EPC is new **or in a different zone**: creates new `TagPresence` with `entered_at=timestamp`, stores it, returns `(presence, True)`.
  - `get(epc) -> TagPresence | None`, `get_all() -> list[TagPresence]`, `get_by_zone(zone) -> list[TagPresence]`, `count_by_zone(zone) -> int`, `active_count() -> int`, `remove(epc)`.
  - `search(epc_prefix: str | None, zone: str | None) -> list[TagPresence]` — case-insensitive EPC prefix match + optional zone filter; either filter is skipped when `None`.

- **AggregationStage (`pipeline/stages/aggregation/stage.py`):** Determines zone for each event, maintains live `TagStateStore`, and persists zone entry/exit/transition events to the database.
  - `AggregationConfig(BaseModel)`: `zones: list[dict[str, Any]]` (passed to `ZoneMap.from_config`), `tag_timeout_seconds: float = 300.0`.
  - Constructor: `zone_map: ZoneMap` and `tag_state_store: TagStateStore` are public attributes used directly by API route handlers (no `app.state` indirection).
  - Optional `zone_event_repo: ZoneEventRepository | None` — if `None`, zone events are detected but not persisted.
  - Optional `subscription_manager: SubscriptionManager | None` — when set, `process()` calls `subscription_manager.publish_zone_event(event_type, event_dict)` for each zone event so WebSocket clients receive live zone updates.
  - Optional `webhook_manager: WebhookManager | None` — when set, `process()` calls `await webhook_manager.notify(event_type, event_dict)` for each zone event; also calls `notify("tag_first_seen", event_dict)` when `event_type == "zone_entry"` and `event_dict.get("from_zone") is None` (brand-new tag, not a zone transition). Both are `TYPE_CHECKING`-only imports to prevent runtime pipeline→api circular imports.
  - `process(events)`: for each event calls `zone_map.find_zone_for_reader()`, sets `event.zone`. If no zone match, event passes through unchanged. For matched events: detects zone transitions (old zone ≠ new zone) → emits `zone_exit` + `zone_transition` dicts; calls `tag_state_store.update_or_create()` → if new entry → emits `zone_entry` dict. Fan-out: calls `subscription_manager.publish_zone_event()` (synchronous) and `await webhook_manager.notify()` for each dict; then fire-and-forget `asyncio.create_task(_persist_zone_events(...))` for DB writes. Returns all events unchanged (aggregation is non-filtering).
  - `start()`: launches `_timeout_loop()` background task (runs every `tag_timeout_seconds / 2` seconds).
  - `stop()`: cancels timeout task.
  - `_expire_stale_tags()`: evicts EPCs whose `last_seen_at` is older than `tag_timeout_seconds`.
  - **Not** in module-level `STAGE_BUILDERS` — must be registered as a closure in `main.py` (needs `ZoneEventRepository`, `SubscriptionManager`, and `WebhookManager` runtime dependencies).

- **ZoneEventRecord (`database/models.py`):** Time-series table for zone entry/exit/transition events, stored as a TimescaleDB hypertable on `timestamp`.
  - `id` — UUID PK via `gen_random_uuid()`.
  - `event_type` — `String(32)`, indexed; values: `"zone_entry"`, `"zone_exit"`, `"zone_transition"`.
  - `epc` — `String(64)`, indexed.
  - `zone` — nullable `String(128)`, indexed; the zone where the event occurred (`None` for `zone_transition` rows).
  - `from_zone`, `to_zone` — nullable `String(128)`; populated on exit/transition events.
  - `dwell_seconds`, `read_count`, `rssi`, `reader_name`, `antenna_port` — nullable metrics.
  - `enrichment_data` — JSONB nullable; full `EnrichmentData` at time of event.
  - `timestamp` — `DateTime(timezone=True)`, not nullable — event time; hypertable dimension (1-hour chunks, migration `b5c6d7e8f9a0`).
  - `created_at` — `server_default=func.now()`.
  - `__table_args__`: composite `Index("ix_zone_events_epc_timestamp", "epc", "timestamp")`.

- **ZoneEventRepository (`database/repositories/zone_events.py`):** Async repository for zone_events hypertable. Constructor takes `async_sessionmaker`.
  - `bulk_insert_raw(events: list[dict]) -> int` — SQLAlchemy Core INSERT from raw dicts (avoids constructing `ZoneEventCreate` in the stage); used by `AggregationStage._persist_zone_events()`.
  - `get_events_by_zone(zone, event_type, since, until, skip, limit, include_count) -> tuple[list[ZoneEventRecord], int]` — paginated, newest-first; optional `event_type` filter.
  - `get_events_by_epc(epc, since, until, skip, limit, include_count) -> tuple[list[ZoneEventRecord], int]` — paginated, newest-first; all event types.
  - `get_zone_analytics(zone, since, until) -> dict` — runs 4 sub-queries via `asyncio.gather`: `_get_basic_stats()`, `_get_dwell_percentiles()`, `_get_entries_by_hour()`, `_get_occupancy_stats()`. Merges results into one dict (includes `entries_by_hour` key).
  - `_get_basic_stats()` — raw SQL: `COUNT(*) FILTER (WHERE event_type='zone_entry')` for entries, exits; `COUNT(DISTINCT epc)` for unique_tags; `AVG/MIN/MAX(dwell_seconds) FILTER (WHERE event_type IN ('zone_exit', 'zone_transition'))`.
  - `_get_dwell_percentiles()` — raw SQL: `percentile_cont(0.5/0.9/0.99) WITHIN GROUP (ORDER BY dwell_seconds)` on exit+transition rows.
  - `_get_entries_by_hour()` — raw SQL: `EXTRACT(HOUR FROM timestamp AT TIME ZONE 'UTC')` grouped; returns `list[{"hour": int, "count": int}]`.
  - `_get_occupancy_stats()` — raw SQL CTE using `time_bucket('1 hour', timestamp)` to compute unique EPCs per bucket; outer query takes `MAX` and `AVG`.
  - All raw SQL methods use `text()` with named bind parameters; results accessed via `row._mapping`.

- **Zones API (`api/routes/zones.py`):** `APIRouter(prefix="/api/v1/zones", tags=["zones"])`. All endpoints require the aggregation stage to be in the pipeline; raises HTTP 503 via `_get_aggregation_stage(engine)` helper if absent (local import of `AggregationStage` inside helper to avoid circular imports).
  - `GET /api/v1/zones` → `list[ZoneStatusResponse]` — live occupancy for all configured zones; reads `zone_map.all_zones()` + `tag_state_store.count_by_zone()`. No DB queries — suitable for fast polling.
  - `GET /api/v1/zones/{zone_name}` → `ZoneStatusResponse` with `tags` list; 404 if zone not in config. Calls `tag_state_store.get_by_zone(zone_name)`.
  - `GET /api/v1/zones/{zone_name}/events` → `PaginatedResponse[ZoneEventResponse]`; query params: `event_type`, `TimeRangeParams`, `PaginationParams`. Validates zone exists in config (404) before querying DB.
  - `GET /api/v1/zones/{zone_name}/analytics` → `ZoneAnalyticsResponse`; query params: `period` (`"hour"|"day"|"week"`, default `"day"`), `since`, `until`. `since`/`until` override `period`. Validates zone + `since < until` (HTTP 400). Calls `repo.get_zone_analytics()`.

- **Tags API (`api/routes/tags.py`):** `APIRouter(prefix="/api/v1/tags", tags=["tags"])`. Route declaration order is critical: `GET ""`, `GET /search` declared before `GET /{epc}` to prevent FastAPI treating `"search"` as an EPC.
  - `GET /api/v1/tags` → `PaginatedResponse[TagPresenceResponse]` — in-memory snapshot of all currently-tracked tags; query params: `zone`, `epc_prefix`. Calls `tag_state_store.search()`, sorts by EPC, in-memory pagination.
  - `GET /api/v1/tags/search?q=...` → `PaginatedResponse[TagTrackResponse]` — searches item master DB (`list_filtered(search=q)`) + live state store (`search(epc_prefix=q.upper())`); combines and deduplicates EPCs; returns lightweight `TagTrackResponse` (empty `recent_reads` / `zone_history` for performance).
  - `GET /api/v1/tags/{epc}` → `TagTrackResponse`; normalises EPC to upper-case. Fetches presence from `tag_state_store`, enrichment from `enrichment_stage._cache`, then concurrently fetches the 20 most recent reads and 50 most recent zone events via `asyncio.gather`. Returns HTTP 404 if absent from state store **and** no DB records exist.
  - `GET /api/v1/tags/{epc}/reads` → `PaginatedResponse[TagReadResponse]`; uses `TimeRangeParams`. Calls `read_repo.query_filtered(epc=epc_upper, ...)`.
  - `GET /api/v1/tags/{epc}/events` → `PaginatedResponse[ZoneEventResponse]`; uses `TimeRangeParams`. Calls `zone_event_repo.get_events_by_epc(epc=epc_upper, ...)`.
  - `_get_enrichment_cache(engine)` helper: calls `engine.get_stage(EnrichmentStage)` (local import); returns `stage._cache` or `{}` if stage absent (no 503 — enrichment is optional).

- **SubscriptionManager (`api/subscriptions.py`):** Fan-out manager for real-time SSE and WebSocket clients. Two separate subscription dicts: `_subscriptions` (SSE) and `_ws_subscriptions` (WebSocket). Key design points:
  - **SSE subscriptions:** `subscribe(filter_epc, filter_zone) -> tuple[str, asyncio.Queue]` — creates a `_Subscription` dataclass with an `asyncio.Queue(maxsize=1000)`; queue holds `TagReadEvent` objects. Must call `unsubscribe(sub_id)` on disconnect.
  - `unsubscribe(sub_id)` — removes the SSE subscription dict entry.
  - **WebSocket subscriptions:** `subscribe_ws(filter_epc, filter_zone, event_types) -> tuple[str, asyncio.Queue]` — creates a `_WsSubscription` dataclass with `event_types: frozenset[str] | None` (None = all types accepted). Queue holds `TagReadEvent | tuple[str, dict]` — handler uses `isinstance(item, TagReadEvent)` to dispatch. Must call `unsubscribe_ws(sub_id)` on disconnect.
  - `unsubscribe_ws(sub_id)` — removes the WS subscription dict entry.
  - `set_webhook_manager(webhook_manager)` — wires in the `WebhookManager` after construction (cannot pass at init time — webhook manager is created after subscription manager in lifespan). When set, `publish()` schedules `webhook_manager.notify("tag_first_seen", event)` via `asyncio.get_running_loop().create_task()` (wrapped in try/except RuntimeError).
  - `publish(event: TagReadEvent)` — synchronous fan-out via `put_nowait` to: (1) SSE queues matching `filter_epc`/`filter_zone`; (2) WS queues where `"read" in event_types`; (3) schedules webhook `tag_first_seen` notify if webhook manager is wired in. Full queues silently drop events — never blocks the pipeline.
  - `publish_zone_event(event_type, event_dict)` — fans out `(event_type, event_dict)` tuples to WS queues only. Zone filter checks `event_dict.get("zone")`, `"from_zone"`, and `"to_zone"` — matches if `filter_zone` appears in any of them.
  - `active_count() -> int` — SSE subscription count. `ws_active_count() -> int` — WebSocket subscription count.
  - Created synchronously at startup in `main.py`, stored on `app.state.subscription_manager`. No `start()`/`stop()` needed. `get_subscription_manager(request)` dependency returns `Any` (no runtime import) to avoid a pipeline→api circular dependency in `db_writer.py`.
  - Circular import guard: `api/subscriptions.py` imports `TagReadEvent` from `pipeline/base.py`. `pipeline/stages/db_writer.py` and `aggregation/stage.py` import `SubscriptionManager` / `WebhookManager` under `TYPE_CHECKING` only — safe because `from __future__ import annotations` makes all annotations lazy strings.

- **Tag reads API (`api/routes/tag_reads.py`):** `APIRouter(prefix="/api/v1/reads", tags=["tag-reads"])`. Three endpoints, all using `TagReadResponse` / `PaginatedResponse[TagReadResponse]`.
  - `GET /api/v1/reads` (registered as `@router.get("")`) — filtered + paginated history. Query params: `epc`, `zone`, `reader_name`, `antenna_port`, `min_rssi`, `max_rssi`, `sku`, `category` (all optional), plus `count: bool = True`. When `count=False` the `COUNT(*)` is skipped and `total=-1` (document this tradeoff in API docs for large-dataset clients). Uses `PaginationParams`, `TimeRangeParams`, `SortParams` deps. Calls `repo.query_filtered(...)`.
  - `GET /api/v1/reads/latest` — most recent read per unique EPC (current inventory snapshot). Query params: `zone`, `since` (default 1 hour ago), `count: bool`. Uses `repo.query_latest_per_epc(...)`. Results ordered by EPC because `DISTINCT ON` forces epc-first ORDER BY.
  - `GET /api/v1/reads/stream` — real-time SSE via `StreamingResponse(media_type="text/event-stream")`. Query params: `epc`, `zone` (optional stream filters). Returns `event: tag_read\ndata: {json}\n\n` per event, `": heartbeat\n\n"` comment every 15 s (via `asyncio.wait_for(queue.get(), timeout=15.0)`). Subscription is cleaned up in the generator's `finally` block on disconnect. No `sse-starlette` dependency — uses `StreamingResponse` directly with `X-Accel-Buffering: no` header (disables nginx buffering).
  - **Static routes `/latest` and `/stream` are declared before the parameterised `GET ""`** — FastAPI matches in declaration order; declaring the empty-string route first would shadow the named sub-paths.
  - `_event_to_response(event: TagReadEvent) -> TagReadResponse` helper: maps live pipeline event to response schema. Generates a fresh `uuid.uuid4()` for `id` (event not yet committed), sets `pipeline_timestamp=datetime.now(UTC)`, reads `event.timestamp` → `read_timestamp`, reads `event.enrichment` for denormalised fields.
  - `has_more` in `PaginatedResponse`: `True` when `total == -1 and len(items) == limit` (count skipped, page is full) OR `total > 0 and skip + len(items) < total` (normal case).

- **Enrichment stage tests (`tests/test_enrichment.py`):** 46 unit tests, no database required. Mock the repository with `repo.get_all_as_dict = AsyncMock(return_value=dict(...))`. Create transient `ItemMaster` instances with keyword args (no DB session needed — SQLAlchemy mapped classes are just Python objects when instantiated without a session). Prometheus counter assertions: read value with `REGISTRY.get_sample_value(name) or 0.0` before and after, check the delta. Cache atomicity test: `asyncio.gather(_refresh_cache(), process(events))` — asserts no exceptions and all enrichment objects are valid `EnrichmentData` instances. DB-error resilience: call `_refresh_cache()` directly, catch the exception, assert stale cache is intact.
- **Item master repo integration tests (`tests/test_item_master_repo.py`):** Marked `@pytest.mark.integration`. Module-scoped engine and session factory (one connection pool for the whole test run). Per-test cleanup via `autouse=True` fixture: `TRUNCATE TABLE item_master RESTART IDENTITY CASCADE`. Test DB URL: `postgresql+asyncpg://rfid:rfid_dev_password@localhost:5432/rfid_middleware` (same credentials as docker-compose, `timescaledb` host replaced with `localhost`). Module-level skip: `socket.create_connection(("localhost", 5432), timeout=2)` — skips entire module if DB is unreachable.
- **Item master API integration tests (`tests/test_item_master_api.py`):** Marked `@pytest.mark.integration`. Override repository dependency: `app.dependency_overrides[get_item_master_repo] = lambda: ItemMasterRepository(session_factory)`. Uses `ASGITransport` without lifespan — no MQTT/DB init needed, only the dependency override provides DB access. Same autouse truncate fixture as repo tests. Route ordering sanity: `GET /api/v1/items/stats` and `POST /api/v1/items/bulk` must hit static handlers, not fall through to `/{epc}` — verified explicitly. Soft-deleted items: `GET /{epc}` returns 200 with `is_active=False` (no `is_active` filter in `get_by_epc`); `GET /api/v1/items` excludes them (uses `list_filtered` which filters `is_active=True`). CSV import: construct `io.BytesIO(csv_content.encode())` and pass as `files={"file": ("name.csv", bytes_io, "text/csv")}`.
- **Enrichment integration tests (`tests/test_integration_enrichment.py`):** Marked `@pytest.mark.integration`. Requires **DB only** — no Mosquitto needed. Drives the pipeline directly with `make_event()` objects, bypassing MQTT entirely. Known EPCs: `TRUNCATE` + insert via `ItemMasterRepository.create()`. Tests: full pipeline pass/filter modes, dedup+filter+enrichment chain, manual `_refresh_cache()` after inserting new rows, background refresh loop with `cache_refresh_interval_seconds=0.1` + `asyncio.sleep(0.4)`, stats accuracy.
- **RetentionManager (`database/retention.py`):** Standalone async service (not a pipeline stage) that periodically purges old data from TimescaleDB using `drop_chunks`. Key design points:
  - `RetentionConfig`: `enabled` (True), `raw_reads_retention_days` (30), `zone_events_retention_days` (90), `zone_summaries_retention_days` (365), `check_interval_hours` (6.0), `run_at_startup` (True). Nested under `database.retention` in YAML and as `DatabaseSettings.retention: RetentionConfig`. `RetentionConfig` is imported from `database/retention.py` into `config/settings.py` — the only cross-layer import in settings; acceptable because `RetentionConfig` is a pure Pydantic model with no side effects.
  - Constructor takes `config: RetentionConfig` and `tag_read_repo: TagReadRepository`. Zone event / summary repos are not yet implemented — config fields for them exist but the manager skips those operations with a debug-level log, ready for future wiring.
  - `start()`: if `run_at_startup`, calls `_run_retention()` immediately (failure is caught and logged, does not block startup). Then launches `_retention_loop()` as a named `asyncio.Task("retention_loop")`.
  - `stop()`: cancels and awaits the background task; called during shutdown **before** `pipeline.stop()` (so the DB engine is still alive).
  - `_retention_loop()`: `asyncio.sleep(check_interval_hours * 3600)` then `_run_retention()`, forever. Non-`CancelledError` exceptions are caught, logged, and swallowed — a transient DB failure must not permanently stop future purges. `CancelledError` is re-raised.
  - `_run_retention()`: calculates `now - timedelta(days=raw_reads_retention_days)` cutoff, calls `tag_read_repo.delete_older_than(cutoff)` (which uses TimescaleDB `drop_chunks`), logs purge count, updates Prometheus metrics. Raises on error so `_retention_loop` can log and continue, or `start()` can catch the startup failure.
  - 3 Prometheus metrics (all in `observability/metrics.py`): `retention_last_run_timestamp` (Gauge — Unix time of last successful run), `retention_runs_total[status]` (Counter — "success" / "error"), `retention_purged_total[table]` (Counter — labeled by table name, e.g. "tag_read_records").
  - **Non-critical during startup:** `RetentionManager.start()` is wrapped in `try/except` in `main.py` — a failure (e.g., DB not ready for `drop_chunks` on first startup) is logged but the app continues. The periodic loop will retry after `check_interval_hours`.
- **Lifecycle test mock pattern (after enrichment + db_writer + RetentionManager added to lifespan):** Lifecycle tests must patch: `rfid_middleware.main.get_session_factory` (so the assert doesn't fire), `rfid_middleware.main.ItemMasterRepository` (with `get_all_as_dict = AsyncMock(return_value={})`), AND `rfid_middleware.main.TagReadRepository` (with `delete_older_than = AsyncMock(return_value=0)` — called by `RetentionManager.start()` at startup because `run_at_startup=True`). Without the `delete_older_than` mock, the real method runs against the mock session factory and produces `RuntimeWarning: coroutine never awaited`. Helper: `_mock_item_repo()` returns `MagicMock()` with `get_all_as_dict = AsyncMock(return_value={})`; `_mock_tag_read_repo()` returns `MagicMock()` with `delete_older_than = AsyncMock(return_value=0)`. Apply all patches before entering `async with lifespan(app):`.
- **DatabaseWriterStage tests (`tests/test_db_writer.py`):** 24 unit tests, no database required. Mock repository: `AsyncMock(side_effect=lambda records: len(records))` — fast, returns count, does not yield to event loop. Helper `_make_stage(repo, ...)` creates a stage with short `flush_interval_seconds=0.5` and `max_buffer_size=50`. Testing time-based flush: `await stage.process([...])` then `await asyncio.sleep(1.2)`. Testing retry/backoff: use a `side_effect` closure that tracks `call_count` and raises `WriteError` on the first N calls. Testing graceful drain: fill buffer, call `stop()` without sleeping — `stop()` drains synchronously before returning. Testing backpressure counter: `asyncio.Queue.put()` calls `self.full()` **three times** per successful put (once in `process()`'s explicit check, once in `Queue.put()`'s `while` guard, once in `Queue.put_nowait()`'s guard) — use `MagicMock(side_effect=[True, False, False])` to trigger the counter without blocking. **Warning:** patching `full()` to always return `True` deadlocks `Queue.put()`'s while loop; wrapping a blocking `put()` in `asyncio.wait_for()` hangs on Windows Python 3.11 ProactorEventLoop.
- **WriteAheadLog tests (`tests/test_wal.py`):** 21 unit tests using `tmp_path` fixture (no DB needed). Helper `_record_dict(epc=...)` builds a dict matching `TagReadCreate` fields for WAL file contents. **Bug fixed in `wal.py`:** `Path("uuid.wal.json").stem` returns `"uuid.wal"` not `"uuid"` — fixed by using `f.name.removesuffix(".wal.json")` in `get_pending()`. Replay test pattern: write WAL file → call `replay(mock_repo)` → assert `bulk_insert` called, file deleted on success / preserved on failure. Corrupt file test: write invalid JSON, assert `get_pending()` / `replay()` skip the file without raising. WAL directory creation: construct stage with `enable_wal=True` and a nested path, call `start()`/`stop()`, assert directory exists.
- **RetentionManager tests (`tests/test_retention.py`):** 17 unit tests, no DB required. Helper `_mock_tag_read_repo()` returns `MagicMock(delete_older_than=AsyncMock(return_value=N))`. Helper `_make_manager(tag_read_repo, ...)` constructs `RetentionManager` with `run_at_startup=False` by default (avoids immediate DB call). Cutoff timing: capture `datetime.now(UTC)` before and after calling `_run_retention()`, assert cutoff is within 5 seconds of `now - timedelta(days=retention_days)`. Background loop test: set `check_interval_hours=0.00001`, call `start()`, `asyncio.sleep(0.1)`, verify `delete_older_than` was called at least twice. Error swallowing: patch repo to raise `Exception`, call `_run_retention()` via loop, assert loop doesn't crash and `retention_runs_total[status="error"]` increments.
- **TagReadRepository integration tests (`tests/test_tag_reads_repo.py`):** 30 tests marked `@pytest.mark.integration`. Module-level skip: `socket.create_connection(("localhost", 5432), timeout=2)`. Per-test cleanup: `TRUNCATE TABLE tag_read_records` via `autouse=True` async fixture. Helper `_make(epc, reader_name, timestamp, zone)` builds a `TagReadCreate` with timezone-aware timestamps. `delete_older_than` test: insert records 5 days old (in old 1-hour chunks) and 5 minutes old (recent chunk), cut off 2 days ago — only old records are dropped because TimescaleDB `drop_chunks` operates on whole chunks; assert `count() == 10` (recent records remain).
- **DatabaseWriterStage integration tests (`tests/test_integration_db_writer.py`):** 9 tests marked `@pytest.mark.integration`. Drives the pipeline directly — no MQTT. Module-level skip: DB socket check. Per-test cleanup: `TRUNCATE TABLE tag_read_records`. Helper `_make_stage(repo)` creates a stage with `flush_interval_seconds=0.5`, `batch_size=20`. Pattern: `engine = PipelineEngine(stages=[stage])` → `start()` → `process(events)` → `asyncio.sleep(2.0)` → `engine.stop()` → assert `repo.count()`. Enrichment test: set `event.enrichment = EnrichmentData(sku=...)` before processing, then query the DB record and assert `sku`, `product_name`, `category`, `enrichment_data` fields. High-volume stress: 500 events, assert `count() == 500` and `stage._stats.dropped == 0` after stop. Back-pressure test: uses `MagicMock(side_effect=[True, False, False])` pattern (same as unit test) to avoid blocking.

- **`PipelineStage` base class (`pipeline/base.py`):** Has two runtime-mutable class attributes: `name: str = ""` — set by `PipelineEngine.from_config()` to the YAML `name` field; and `enabled: bool = True` — when set to `False` at runtime, the engine's `process()` skips the stage (passes events through unchanged without calling the stage's `process()` method). Background tasks inside the stage (prune loops, flush loops) are **not** stopped when disabled — the stage can be re-enabled instantly without a restart.

- **`AppSettings.redact()` (`config/settings.py`):** Returns `model_dump()` with sensitive values replaced. DSN password is stripped with `re.sub(r":[^:/@]+@", ":***@", url)`. A recursive `_deep_redact(dict)` helper then replaces any string value whose key matches `password|secret|key|token|credential` (case-insensitive regex `_SENSITIVE_KEYS`). Used by `GET /api/v1/system/config`.

- **`ReaderClient` (`readers/client.py`):** Full async HTTP client for the Impinj R700 REST API. `ReaderClientError(message, status_code)` — custom exception raised by all methods; carries an HTTP-style `status_code` (503 for connection errors, 504 for timeouts, upstream code for non-2xx). All public methods route through `_request(method, path, *, json, expected_status)` which catches `httpx.HTTPStatusError`, `httpx.TimeoutException`, and `httpx.HTTPError`. `connect()` is idempotent (no-op if already connected); `_get_client()` lazily calls `connect()`. Methods: `get_status()` → `GET /status`; `start_inventory(preset=None)` → `POST /profiles/inventory/presets/{preset}/start`; `stop_inventory()` → `POST /profiles/inventory/stop`; `get_config()` → `GET /profiles/inventory/presets/{preset}`; `update_config(changes)` → `PUT /profiles/inventory/presets/{preset}`; `configure_mqtt(host, port)` → `POST /mqtt/connection`. Default timeout is 5 s (configurable via constructor `timeout` param).

- **System API (`api/routes/system.py`):** `APIRouter(prefix="/api/v1/system", tags=["system"])`. All endpoints use `getattr(request.app.state, key, None)` for graceful no-pipeline operation.
  - `GET /status` → `SystemStatusResponse`. Checks DB via `SELECT 1`; reads MQTT from `app.state.mqtt_subscriber.is_connected`; collects per-stage stats via `engine.get_stages_info()`; reads buffer utilization from `DatabaseWriterStage.get_buffer_usage()` (local import); reads active tag count from `AggregationStage.tag_state_store.active_count()` (local import, returns 0 if absent); computes `tags_per_second = REGISTRY.get_sample_value("db_writer_received_total") / uptime`. Status logic: `"unhealthy"` if DB down; `"degraded"` if MQTT disconnected or buffer > 80%; `"healthy"` otherwise.
  - `GET /metrics` → Prometheus text format via `generate_latest(REGISTRY)` / `CONTENT_TYPE_LATEST`. `include_in_schema=False` (hidden from OpenAPI docs).
  - `GET /pipeline` → `list[PipelineStageDetailResponse]` (name, type, enabled, config, stats for every stage).
  - `POST /pipeline/{stage_name}/enable|disable` → toggles `stage.enabled` flag; returns updated `PipelineStageDetailResponse`; 404 if stage name not found.
  - `GET /config` → `settings.redact()` dict; 503 if `app.state.settings` absent.
  - `POST /retention/run` → fire-and-forget `asyncio.create_task(retention_manager._run_retention())`; returns `{"status": "started"}`; 503 if retention manager absent.

- **Readers API (`api/routes/readers.py`):** `APIRouter(prefix="/api/v1/readers", tags=["readers"])`. Proxies to Impinj R700 REST API via `ReaderClient`. Module-level `_clients: dict[str, ReaderClient]` lazily caches one client per reader name across requests. Requires `app.state.settings` (raises 503 if absent). All handler errors from `ReaderClientError` are mapped to `HTTPException(status_code=exc.status_code)`.
  - `GET ""` → `list[ReaderStatusResponse]` — probes all configured readers concurrently via `asyncio.gather`; offline readers appear with `online: false, error: "..."` rather than failing the request.
  - `GET /{reader_name}` → `ReaderStatusResponse` with full details; 404 if not in config, 503 if unreachable.
  - `POST /{reader_name}/start` — body: `StartInventoryRequest(preset: str | None)`; proxies `start_inventory()`.
  - `POST /{reader_name}/stop` — proxies `stop_inventory()`.
  - `GET /{reader_name}/config` — returns current R700 preset config.
  - `PUT /{reader_name}/config?confirm=false|true` — body: `UpdateReaderConfigRequest(config: dict)`. When `confirm=false` (default): fetches current config and returns a preview `{"current", "proposed", "changes": {key: {"from", "to"}}}` without writing. When `confirm=true`: calls `update_config()`.
  - `POST /{reader_name}/mqtt` — body: `ConfigureMqttRequest(broker_host, broker_port=1883)`; proxies `configure_mqtt()` to point the reader at the middleware's Mosquitto broker.

- **WebhookConfig models (`api/webhooks/models.py`):** Pydantic models for the webhook subsystem.
  - `WebhookFilters(BaseModel)`: `epcs: list[str] | None`, `zones: list[str] | None`, `categories: list[str] | None`. All `None` = no filtering (accept all events).
  - `WebhookConfig(BaseModel)`: `id: str` (default `str(uuid.uuid4())`), `name: str`, `url: str` (validated `http://` or `https://` only), `events: list[Literal["zone_entry", "zone_exit", "zone_transition", "tag_first_seen"]]`, `filters: WebhookFilters` (default empty), `enabled: bool = True`, `secret: str | None = None` (HMAC signing key), `retry_attempts: int = Field(3, ge=0, le=10)`, `timeout_seconds: float = Field(5.0, gt=0, le=60)`.
  - `WebhookUpdate(BaseModel)`: all fields optional, same url validator — for PATCH semantics. `model_dump(exclude_unset=True)` to distinguish unset vs explicitly null.
  - `WebhookDeliveryStats` dataclass: `total_deliveries`, `successful`, `failed`, `total_response_ms`, `last_delivery: datetime | None`, `last_error: str | None`. Computed property `avg_response_ms` — safe division (returns 0.0 if no deliveries).

- **WebhookManager (`api/webhooks/manager.py`):** In-memory CRUD store + async delivery queue with retry and HMAC signing.
  - `_MAX_QUEUE_SIZE = 10_000` — drop oldest on overflow (via `put_nowait`; logs a warning).
  - `_webhooks: dict[str, WebhookConfig]`, `_stats: dict[str, WebhookDeliveryStats]`, `_delivery_queue: asyncio.Queue[tuple[WebhookConfig, str, bytes]]`.
  - `start()`: creates `httpx.AsyncClient(timeout=...)` and launches `_delivery_loop()` background task. `stop()`: cancels loop, closes httpx client.
  - `register(config) -> WebhookConfig` — stores and returns config; initialises stats entry. `unregister(id) -> bool` — removes config + stats, returns `False` if not found. `list_webhooks()`, `get_webhook(id)`, `update_webhook(id, updates) -> WebhookConfig | None`.
  - `async notify(event_type, event)` — iterates enabled webhooks whose `events` list includes `event_type`, calls `_matches_filters(webhook, event)`, builds payload bytes via `_build_payload_bytes()`, puts `(webhook, event_type, payload_bytes)` on the delivery queue via `put_nowait`. Drops if queue full (logs warning, never blocks).
  - `_matches_filters(webhook, event)` — handles both `dict` events (zone events) and `TagReadEvent` objects (tag-read events). Extracts `epc`, relevant zone names, and `category` from enrichment; checks `filters.epcs`, `filters.zones`, `filters.categories`. Any `None` filter list means "accept all". `TYPE_CHECKING`-only import of `TagReadEvent`.
  - `_build_payload(webhook, event_type, event) -> dict` — wraps event in `{"event_type", "timestamp": now.isoformat(), "data": {...}}`. `_build_payload_bytes(...)` — calls `_build_payload()` then `json.dumps(..., default=str).encode()`.
  - `_build_headers(webhook, event_type, payload_bytes)` — sets `Content-Type: application/json`, `X-Webhook-ID`, `X-Webhook-Event`, `X-Webhook-Timestamp`. If `webhook.secret` is set: adds `X-Webhook-Signature: sha256=<hmac.new(secret.encode(), payload_bytes, hashlib.sha256).hexdigest()>`.
  - `async _delivery_loop()` — `await queue.get()` → `await _deliver(webhook, event_type, payload_bytes)`. `CancelledError` exits cleanly.
  - `async _deliver(webhook, event_type, payload_bytes)` — `max_attempts = retry_attempts + 1`; exponential backoff `asyncio.sleep(2 ** (attempt - 1))` between retries. Updates `WebhookDeliveryStats` on each attempt. All retries exhausted → logs error. `httpx.TimeoutException` → logged as timeout.
  - `async deliver_direct(webhook, event_type, payload) -> dict` — bypasses queue, delivers immediately; used by the `POST /{webhook_id}/test` endpoint. Returns `{"success": bool, "status_code": int | None, "response_time_ms": float, "error": str | None}`.
  - `get_stats(id) -> WebhookDeliveryStats | None`.

- **WebSocket endpoint (`api/routes/websocket.py`):** `@router.websocket("/api/v1/ws/events")` — real-time event stream over WebSocket.
  - **Query parameters:** `epc` (exact EPC filter, optional), `zone` (zone name filter, optional), `event_types` (comma-separated, valid values: `"read"`, `"zone_entry"`, `"zone_exit"`, `"zone_transition"`; omit for all types).
  - Closes with code 1011 if `subscription_manager` is absent from `app.state`. Accepts only valid event type tokens — unknown tokens are silently filtered out; if all are invalid, `event_types=None` (accept all).
  - `await websocket.accept()` then `sub_id, queue = sub_manager.subscribe_ws(...)`.
  - **Event loop:** `await asyncio.wait_for(queue.get(), timeout=15.0)` → `TimeoutError` sends heartbeat `{"type": "heartbeat", "timestamp": "..."}`. On item received: `isinstance(item, TagReadEvent)` → `{"type": "tag_read", "data": _tag_read_to_dict(item)}`; else `event_type, event_dict = item` → `{"type": event_type, "data": _zone_dict_to_serialisable(event_dict)}`. `json.dumps(msg, default=str)` handles any remaining non-serialisable types.
  - `_tag_read_to_dict(event)`: mirrors `TagReadResponse` fields; generates fresh `uuid.uuid4()` for `id`; sets `pipeline_timestamp=datetime.now(UTC).isoformat()`.
  - `_zone_dict_to_serialisable(event_dict)`: converts `datetime` values to `.isoformat()` strings.
  - Catches `WebSocketDisconnect` (normal) and generic `Exception` (logs warning). `finally` block always calls `sub_manager.unsubscribe_ws(sub_id)`.
  - Router uses `APIRouter(tags=["websocket"])` (no prefix — the full path is in the decorator). Registered in `api/app.py` via `app.include_router(websocket_router)`.

- **Webhooks REST API (`api/routes/webhooks.py`):** `APIRouter(prefix="/api/v1/webhooks", tags=["webhooks"])`. All endpoints retrieve the `WebhookManager` via `get_webhook_manager(request)` from `api/dependencies.py`.
  - `POST ""` (201) → `WebhookConfig`: always generates a fresh UUID server-side (ignores `id` in request body). Returns the stored config.
  - `GET ""` → `list[WebhookConfig]`: all registered webhooks.
  - `GET /{webhook_id}` → `WebhookConfig`: 404 if not found.
  - `PATCH /{webhook_id}` → `WebhookConfig`: partial update via `WebhookUpdate`; 404 if not found.
  - `DELETE /{webhook_id}` (204, `response_class=Response`) → `Response(status_code=204)`: 404 if not found.
  - `POST /{webhook_id}/test` → `{"success": bool, "status_code": int | None, "response_time_ms": float, "error": str | None}`: sends a synthetic `zone_entry` payload directly (bypasses queue) via `mgr.deliver_direct()`. 404 if not found.
  - `GET /{webhook_id}/stats` → `{"total_deliveries", "successful", "failed", "avg_response_ms", "last_delivery", "last_error"}`: returns zeroed dict when no deliveries have occurred yet. 404 if not found.
  - Static paths (`""`, `/{id}/test`, `/{id}/stats`) are declared before `/{id}` — FastAPI matches routes in declaration order.

## Known Gotchas

- **structlog 25.x:** Use `structlog.processors.JSONRenderer()` not `structlog.JSONRenderer()`. Use `structlog.stdlib.LoggerFactory()` not `PrintLoggerFactory()` when using `filter_by_level`.
- **Docker on Windows:** Docker Desktop binary is at `C:\Program Files\Docker\Docker\resources\bin\docker.exe` — may not be on PATH in all shells.
- **`docker cp` on Windows/Git Bash:** MSYS path conversion mangles Windows source paths with `\\?\` prefix, causing "io: read/write on closed pipe". Workaround — pipe content via stdin instead:
  ```bash
  docker exec -i <container> bash -c 'python3 -c "import sys; open(\"/app/dest.py\", \"w\").write(sys.stdin.read())"' < local_file.py
  ```
- **Container image is prod-only:** The Dockerfile installs only `pip install .` (no dev extras). `pytest` is not present; install it with `pip install pytest pytest-asyncio` inside the container for ad-hoc test runs.
- **R700 readers:** Use `verify=False` with httpx — readers use self-signed TLS certs.
- **httpx ASGITransport does not send ASGI lifespan events:** `httpx.AsyncClient(transport=ASGITransport(app=app))` does not trigger `lifespan.startup` / `lifespan.shutdown`. Lifecycle tests must trigger the lifespan manually with `async with lifespan(app):` and use httpx only for HTTP assertions within that block. (Starlette's `TestClient` does handle lifespan events, but we use httpx for async tests.)
- **Docker healthchecks:** mosquitto uses `mosquitto_sub -t $$SYS/# -C 1 -W 3`; timescaledb uses `pg_isready`. Both must pass before middleware starts (`condition: service_healthy`).
- **FastAPI 204 with `response_class`:** `@router.delete("/{epc}", status_code=204)` with `-> None` raises `AssertionError: Status code 204 must not have a response body` in newer FastAPI. Fix: add `response_class=Response` to the decorator and explicitly `return Response(status_code=204)` in the handler body. Import `from fastapi.responses import Response`.
- **WAL `Path.stem` on double-extension files:** `Path("uuid.wal.json").stem` returns `"uuid.wal"` (only strips the last extension), not `"uuid"`. This caused `mark_complete()` to look for `"uuid.wal.wal.json"` (nonexistent), leaving WAL files on disk after successful replay. Fix: `f.name.removesuffix(".wal.json")` in `get_pending()`.
- **Testing asyncio.Queue backpressure counter:** `asyncio.Queue.put()` calls `self.full()` three times per successful put: (1) `process()`'s explicit `if` check, (2) `Queue.put()`'s `while` guard, (3) `Queue.put_nowait()`'s `if` guard. To test only the counter increment without blocking, use `MagicMock(side_effect=[True, False, False])` — the first `True` fires the counter, the two `False` values let `put()` complete without suspending. Never patch `full()` to always return `True`; this traps `Queue.put()` in an infinite `while` loop.
- **`asyncio.wait_for` + blocking `Queue.put()` on Windows:** On Python 3.11 Windows (ProactorEventLoop), wrapping a coroutine that blocks on `asyncio.Queue.put()` inside `asyncio.wait_for(coro, timeout)` can hang indefinitely — the timeout callback never fires because the event loop's selector gets stuck. Avoid using `wait_for` around any code that may block on a full queue. Test back-pressure behaviour by mocking `full()` instead of genuinely filling the buffer.

## Coding Conventions

- Python 3.11+, `from __future__ import annotations` in all files
- asyncio throughout — no sync database or HTTP calls
- Type hints on all function signatures
- Pydantic v2 models with `model_config` (not v1 Config class)
- `pathlib.Path` for file operations
- structlog for all application logging (not stdlib `logging` directly)
