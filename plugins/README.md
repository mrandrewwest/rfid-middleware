# Writing Pipeline Plugins

This guide covers everything you need to build custom pipeline plugins
for the RFID middleware. Plugins let you add processing stages without
modifying the core codebase.

## Quick Start

1. Create a `.py` file in the `plugins/` directory (or a subdirectory).
2. Define a class that extends `PluginStage`.
3. Implement the `process` method.
4. Add the plugin to `config/default.yaml`.
5. Restart the middleware (or use the hot-reload API).

```python
from rfid_middleware.pipeline import PluginContext, PluginStage, TagReadEvent


class MyPlugin(PluginStage):
    stage_type = "my_plugin"

    def __init__(self, config: dict, context: PluginContext) -> None:
        super().__init__(config, context)
        self._threshold = config.get("threshold", -50.0)

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        return [e for e in events if e.rssi >= self._threshold]
```

Save as `plugins/my_plugin.py`, then add to `config/default.yaml`:

```yaml
pipeline:
  stages:
    - name: deduplication
      type: dedup
      # ...existing stages...

    - name: my-custom-filter       # <-- your plugin, interleaved at this position
      type: plugin
      file: my_plugin.py
      class_name: MyPlugin
      enabled: true
      config:
        threshold: -55.0

    - name: enrichment
      type: enrichment
      # ...remaining stages...
```

## Plugin Structure

Every plugin must:

- Extend `PluginStage` (from `rfid_middleware.pipeline`).
- Accept `(config: dict, context: PluginContext)` as the first two
  constructor parameters after `self`.
- Implement `async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]`.

```python
from __future__ import annotations

from typing import Any

from rfid_middleware.pipeline import PluginContext, PluginStage, TagReadEvent


class MinimalPlugin(PluginStage):
    """The absolute minimum viable plugin."""

    stage_type = "minimal"

    def __init__(self, config: dict[str, Any], context: PluginContext) -> None:
        super().__init__(config, context)

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        # Return events unchanged (pass-through).
        return events
```

### What `super().__init__()` gives you

Calling `super().__init__(config, context)` stores:

| Attribute       | Type            | Description                              |
|-----------------|-----------------|------------------------------------------|
| `self._config`  | `dict`          | Raw config dict from YAML                |
| `self._context` | `PluginContext`  | Service bundle (DB, HTTP, caches, etc.)  |
| `self._logger`  | structlog logger | Pre-bound with `plugin=self.name`        |

Access via the read-only properties `self.config` and `self.context`.

## The PluginContext

Your plugin receives a `PluginContext` at construction time. This is a
shared, read-only service bundle providing controlled access to the
middleware's internals.

### Database

| Attribute          | Type                  | Description                              |
|--------------------|-----------------------|------------------------------------------|
| `session_factory`  | `async_sessionmaker`  | Raw DB session factory for custom SQL    |
| `tag_read_repo`    | `TagReadRepository`   | Read/write tag read history              |
| `item_master_repo` | `ItemMasterRepository`| Look up / manage item master data        |
| `zone_event_repo`  | `ZoneEventRepository` | Read zone event history                  |

```python
# Example: query recent reads for an EPC using the repository
reads = await self.context.tag_read_repo.query_by_epc("E28011700000021519A04BC8")

# Example: run custom SQL with the session factory
async with self.context.session_factory() as session:
    result = await session.execute(text("SELECT COUNT(*) FROM my_table"))
    count = result.scalar()
```

### HTTP Client

| Attribute     | Type               | Description                              |
|---------------|--------------------|------------------------------------------|
| `http_client` | `httpx.AsyncClient`| Shared async HTTP client (do NOT close)  |

```python
# Example: POST to an external service
response = await self.context.http_client.post(
    "http://192.168.1.50:8080/api/events",
    json={"epc": event.epc, "rssi": event.rssi},
    timeout=5.0,
)
response.raise_for_status()
```

The HTTP client is shared across all plugins and the core middleware.
Never call `.aclose()` on it.

### Configuration and Observability

| Attribute      | Type          | Description                              |
|----------------|---------------|------------------------------------------|
| `app_settings` | `AppSettings` | Full application config (read-only)      |
| `logger`       | structlog     | Bind extra fields with `.bind()`         |

```python
# Example: read a setting
db_url = self.context.app_settings.database.url

# Example: structured logging
self._logger.info("my_event", epc=event.epc, custom_field="value")
```

### Real-time Fan-out

| Attribute              | Type                  | Description                              |
|------------------------|-----------------------|------------------------------------------|
| `subscription_manager` | `SubscriptionManager` | Publish live events to SSE/WS clients    |

```python
# Example: push an event to all connected SSE and WebSocket clients
self.context.subscription_manager.publish(event)
```

### Optional Shared State

These may be `None` if the corresponding built-in stage is disabled.

| Attribute          | Type                              | Description                          |
|--------------------|-----------------------------------|--------------------------------------|
| `enrichment_cache` | `dict[str, EnrichmentData] | None`| Live item-master cache snapshot      |
| `zone_map`         | `ZoneMap | None`                   | Zone-to-reader mapping               |

Use the convenience accessors instead of accessing these directly:

```python
# Safe enrichment lookup (returns None when cache absent or EPC unknown)
data = self.context.get_enrichment(event.epc)
if data:
    print(data.sku, data.product_name, data.category)

# Safe zone resolution (returns None when zone map absent or no match)
zone = self.context.resolve_zone(event.reader_name, event.antenna_port)
```

## Configuration

Plugin config flows from YAML into your constructor as a plain `dict`:

```yaml
# config/default.yaml
pipeline:
  stages:
    - name: my-plugin
      type: plugin
      file: my_plugin.py          # relative to plugins/ directory
      class_name: MyPlugin
      enabled: true
      config:                      # <-- this dict becomes your `config` parameter
        threshold: -55.0
        mode: strict
        allowed_zones:
          - dock-door-1
          - staging-area
```

```python
def __init__(self, config: dict, context: PluginContext) -> None:
    super().__init__(config, context)
    self._threshold = config.get("threshold", -50.0)
    self._mode = config.get("mode", "permissive")
    self._zones = frozenset(config.get("allowed_zones", []))
```

Validate config in the constructor. Raising an exception here prevents
the plugin from loading and gives a clear error message.

### File-based vs package-based plugins

| Source  | YAML field | Description                                    |
|---------|------------|------------------------------------------------|
| File    | `file`     | Path relative to `plugins.directory`           |
| Package | `module`   | Dotted import path (e.g., `my_pkg.my_module`)  |

Exactly one of `file` or `module` must be set. Both or neither is an error.

## Lifecycle

### Construction

1. The loader imports the module (file or package).
2. It validates the class (correct base class, `process` implemented,
   correct constructor signature).
3. It calls `cls(config=spec.config, context=plugin_context)`.
4. It sets `instance.name` from the YAML `name` field.

### `start()`

Called after all stages are constructed, before the MQTT subscriber
begins delivering events. Use this for:

- Rebinding the logger (since `self.name` is now set).
- Launching background tasks.
- Opening connections or creating resources.
- One-time initialization that requires async I/O.

```python
async def start(self) -> None:
    self._logger = self._context.logger.bind(plugin=self.name)
    self._task = asyncio.create_task(self._background_work())
```

If `start()` raises, the plugin is auto-disabled (not fatal to the
middleware). Other plugins and built-in stages continue normally.

### `process()`

Called for every batch of tag read events. The engine passes the full
batch as a list. Return the (possibly filtered or modified) list.

- Return the same list to pass all events through.
- Return a shorter list to filter events.
- Modify events in-place (e.g., `event.epc = transformed_epc`).
- Return `[]` to drop all events (short-circuits remaining stages).

### `stop()`

Called during shutdown, in reverse pipeline order. Use this for:

- Cancelling background tasks.
- Flushing buffers.
- Closing resources.

```python
async def stop(self) -> None:
    if self._task is not None:
        self._task.cancel()
        try:
            await self._task
        except asyncio.CancelledError:
            pass
    # Flush any buffered data before the DB connection closes.
    await self._flush()
```

The engine calls `stop()` on every stage even if one raises, so your
cleanup will always run.

## Error Handling

### What happens when `process()` raises

1. The exception is caught by the engine.
2. The batch passes through unchanged (as if the plugin wasn't there).
3. A consecutive error counter increments for your plugin.
4. `pipeline_plugin_errors_total` Prometheus counter increments.
5. The error and batch size are logged.

### Auto-disable behavior

When the consecutive error count reaches `max_consecutive_errors`
(default: 10, configurable in `plugins.error_tolerance`), the engine
automatically disables the plugin:

```yaml
plugins:
  error_tolerance:
    max_consecutive_errors: 10
    disable_on_error: true
    log_events_on_error: true
```

The counter resets to zero on the first successful `process()` call.
A disabled plugin can be re-enabled via the API or by reloading.

## Hot Reloading

During development you can reload a plugin without restarting the
middleware:

```bash
# Reload a running plugin from disk
curl -X POST http://localhost:8000/api/v1/plugins/my-plugin/reload
```

The reload endpoint:

1. Invalidates the Python module cache.
2. Re-imports the file from disk.
3. Stops the old plugin instance.
4. Swaps in the new instance.
5. Starts the new instance.
6. Resets error counters and stats.

If the reload fails (e.g., syntax error), the old plugin is kept running.

### Other management endpoints

```bash
# List all loaded plugins
curl http://localhost:8000/api/v1/plugins

# Get plugin details
curl http://localhost:8000/api/v1/plugins/my-plugin

# Get processing stats
curl http://localhost:8000/api/v1/plugins/my-plugin/stats

# Disable / enable a plugin at runtime
curl -X POST http://localhost:8000/api/v1/plugins/my-plugin/disable
curl -X POST http://localhost:8000/api/v1/plugins/my-plugin/enable

# Scan the plugin directory for available files
curl http://localhost:8000/api/v1/plugins/available

# Validate a plugin without loading it
curl -X POST http://localhost:8000/api/v1/plugins/validate \
  -H "Content-Type: application/json" \
  -d '{"name": "test", "file": "my_plugin.py", "class_name": "MyPlugin"}'
```

## Accessing Services

### Database

Use the pre-constructed repositories for standard operations:

```python
# Tag reads
reads, total = await self.context.tag_read_repo.query_filtered(
    epc="E28011700000021519A04BC8", limit=10
)

# Item master
item = await self.context.item_master_repo.get_by_epc("E28011700000021519A04BC8")

# Zone events
events, total = await self.context.zone_event_repo.get_events_by_zone(
    "dock-door-1", limit=50
)
```

For custom tables or queries, use the raw session factory:

```python
from sqlalchemy import text

async with self.context.session_factory() as session:
    await session.execute(text("""
        CREATE TABLE IF NOT EXISTS my_table (
            id SERIAL PRIMARY KEY,
            epc VARCHAR(64),
            data JSONB
        )
    """))
    await session.commit()
```

### HTTP Client

The shared `httpx.AsyncClient` is pre-configured with a 5-second timeout:

```python
response = await self.context.http_client.get("http://reader-01:14150/status")
data = response.json()
```

For different timeout needs, pass `timeout=` per request:

```python
response = await self.context.http_client.post(
    url, json=payload, timeout=30.0
)
```

### Enrichment Cache

The enrichment cache maps EPCs to `EnrichmentData` objects with business
metadata from the item master:

```python
data = self.context.get_enrichment(event.epc)
if data:
    # data.sku, data.product_name, data.category, data.description,
    # data.location, data.owner, data.metadata (dict)
    self._logger.info("enriched", sku=data.sku, category=data.category)
```

Returns `None` when the enrichment stage is not active or the EPC is
not in the item master.

### Zone Map

Resolve reader + antenna combinations to zone names:

```python
zone = self.context.resolve_zone(event.reader_name, event.antenna_port)
if zone:
    self._logger.info("zone_resolved", zone=zone)
```

### Subscription Manager (publishing to WebSocket/SSE)

Push events to connected real-time clients:

```python
# Push a tag read event to all SSE and WebSocket subscribers
self.context.subscription_manager.publish(event)
```

This is useful for plugins that generate synthetic events or want to
ensure specific events reach live dashboards.

## Testing Your Plugin

Use the same test patterns as the core test suite. Create a test file
alongside your plugin or in the `tests/` directory.

### Basic unit test

```python
import pytest
from unittest.mock import AsyncMock, MagicMock

from tests.helpers import make_event

# Import your plugin
from plugins.examples.rssi_logger import RssiLoggerPlugin


def _make_context():
    """Build a minimal mock PluginContext for testing."""
    ctx = MagicMock()
    ctx.logger = MagicMock()
    ctx.logger.bind = MagicMock(return_value=ctx.logger)
    ctx.logger.debug = MagicMock()
    ctx.logger.info = MagicMock()
    ctx.logger.warning = MagicMock()
    ctx.http_client = AsyncMock()
    ctx.get_enrichment = MagicMock(return_value=None)
    ctx.resolve_zone = MagicMock(return_value=None)
    ctx.session_factory = AsyncMock()
    return ctx


@pytest.mark.asyncio
async def test_rssi_logger_passes_all_events():
    ctx = _make_context()
    plugin = RssiLoggerPlugin(config={"log_level": "info"}, context=ctx)
    plugin.name = "test-logger"
    await plugin.start()

    events = [make_event(epc="E280AAAA"), make_event(epc="E280BBBB")]
    result = await plugin.process(events)

    assert len(result) == 2
    assert result == events
```

### Testing with the pipeline engine

```python
from rfid_middleware.pipeline.engine import PipelineEngine

@pytest.mark.asyncio
async def test_plugin_in_pipeline():
    ctx = _make_context()
    plugin = RssiLoggerPlugin(config={}, context=ctx)

    engine = PipelineEngine(stages=[plugin])
    await engine.start()

    events = [make_event()]
    result = await engine.process(events)
    assert len(result) == 1

    await engine.stop()
```

### Run tests

```bash
# Run all unit tests
pytest

# Run a specific test file
pytest tests/test_my_plugin.py -v

# Run integration tests (requires Docker services)
pytest -m integration
```

## Best Practices

- **Don't block the event loop.** Use `async` for all I/O. If you must
  run CPU-heavy work, use `asyncio.to_thread()`.

- **Don't mutate shared state.** `enrichment_cache` and `zone_map` are
  shared references. Use repositories for writes.

- **Handle errors gracefully.** Don't let an exception in one event
  crash the entire batch. Catch per-event errors and log them.

- **Log with structlog.** Use `self._logger` with structured key-value
  pairs. Avoid `print()`.

- **Keep `process()` fast.** Buffer heavy work (HTTP calls, DB writes)
  for background tasks launched in `start()`. Use fire-and-forget
  `asyncio.create_task()` for non-critical side effects.

- **Use `start()` / `stop()` for background tasks.** Never launch tasks
  in `__init__` or rely on `__del__` for cleanup.

- **Implement `get_stats()`.** Return a dict of metrics for the
  `/api/v1/plugins/{name}/stats` endpoint. This makes your plugin
  observable without custom instrumentation.

- **Validate config in the constructor.** Raise `ValueError` for invalid
  config so the loader gives a clear error at startup.

- **Don't close the HTTP client.** It is shared. If you need a client
  with different settings, create your own in `start()` and close it
  in `stop()`.

## Examples

The `plugins/examples/` directory contains five fully-working plugins
that demonstrate the complete plugin API:

| File                | What it demonstrates                              |
|---------------------|---------------------------------------------------|
| `rssi_logger.py`    | Simplest possible plugin: logging, config access   |
| `epc_transformer.py`| Event mutation, config validation, `get_stats()`  |
| `http_forwarder.py` | HTTP client, batching, background flush, zone filter|
| `threshold_alert.py`| Stateful processing (cooldowns), webhooks, enrichment|
| `database_writer.py`| Custom DB tables, session factory, buffered writes  |

Each file includes a docstring with the YAML config needed to enable it.
