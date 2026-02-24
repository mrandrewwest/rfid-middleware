"""Tests for the plugin loader — discovery, loading, validation, and instantiation.

Covers file-based and module-based loading, all validation checks, load_all
batch semantics, scan_directory filtering, and PluginSpec model validation.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from rfid_middleware.pipeline.plugins.exceptions import PluginLoadError
from rfid_middleware.pipeline.plugins.loader import PluginLoader
from rfid_middleware.pipeline.plugins.spec import PluginSpec

# ---------------------------------------------------------------------------
# Plugin source code constants
# ---------------------------------------------------------------------------

VALID_PLUGIN = '''\
from rfid_middleware.pipeline.plugin_base import PluginStage
from rfid_middleware.pipeline.base import TagReadEvent
from typing import Any

class TestPlugin(PluginStage):
    """A test plugin that passes everything through."""

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        return events
'''

FILTERING_PLUGIN = '''\
from rfid_middleware.pipeline.plugin_base import PluginStage
from rfid_middleware.pipeline.base import TagReadEvent
from typing import Any

class FilterPlugin(PluginStage):
    """Drops events with RSSI below a configurable threshold."""

    def __init__(self, config: dict[str, Any], context) -> None:
        super().__init__(config, context)
        self._threshold = config.get("threshold", -50.0)

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        return [e for e in events if e.rssi >= self._threshold]
'''

MUTATING_PLUGIN = '''\
from rfid_middleware.pipeline.plugin_base import PluginStage
from rfid_middleware.pipeline.base import TagReadEvent
from typing import Any

class MutatePlugin(PluginStage):
    """Uppercases every EPC."""

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        for e in events:
            e.epc = e.epc.upper()
        return events
'''

START_STOP_PLUGIN = '''\
from rfid_middleware.pipeline.plugin_base import PluginStage
from rfid_middleware.pipeline.base import TagReadEvent
from typing import Any

class LifecyclePlugin(PluginStage):
    """Tracks start/stop calls."""
    started = False
    stopped = False

    async def start(self) -> None:
        self.__class__.started = True

    async def stop(self) -> None:
        self.__class__.stopped = True

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        return events
'''

CONFIG_ACCESS_PLUGIN = '''\
from rfid_middleware.pipeline.plugin_base import PluginStage
from rfid_middleware.pipeline.base import TagReadEvent
from typing import Any

class ConfigPlugin(PluginStage):
    """Reads config at construction time."""

    def __init__(self, config: dict[str, Any], context) -> None:
        super().__init__(config, context)
        self.threshold = config["threshold"]

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        return events
'''

CONTEXT_ACCESS_PLUGIN = '''\
from rfid_middleware.pipeline.plugin_base import PluginStage
from rfid_middleware.pipeline.base import TagReadEvent
from typing import Any

class ContextPlugin(PluginStage):
    """Accesses context in process()."""

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        for e in events:
            self._context.get_enrichment(e.epc)
        return events
'''

SYNTAX_ERROR_PLUGIN = '''\
def this is not valid python (((
'''

NOT_A_SUBCLASS_PLUGIN = '''\
class NotAPlugin:
    """Not a PluginStage subclass."""
    async def process(self, events):
        return events
'''

WRONG_CONSTRUCTOR_PLUGIN = '''\
from rfid_middleware.pipeline.plugin_base import PluginStage
from rfid_middleware.pipeline.base import TagReadEvent
from typing import Any

class WrongCtorPlugin(PluginStage):
    """Wrong constructor signature."""
    def __init__(self, foo, bar):
        pass

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        return events
'''

CONSTRUCTOR_RAISES_PLUGIN = '''\
from rfid_middleware.pipeline.plugin_base import PluginStage
from rfid_middleware.pipeline.base import TagReadEvent
from typing import Any

class RaisingPlugin(PluginStage):
    """Raises ValueError in constructor."""
    def __init__(self, config: dict[str, Any], context) -> None:
        super().__init__(config, context)
        raise ValueError("intentional failure")

    async def process(self, events: list[TagReadEvent]) -> list[TagReadEvent]:
        return events
'''

ABSTRACT_PROCESS_PLUGIN = '''\
from rfid_middleware.pipeline.plugin_base import PluginStage

class AbstractPlugin(PluginStage):
    """Does not implement process()."""
    pass
'''


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


def _make_context() -> MagicMock:
    """Create a minimal mock PluginContext."""
    ctx = MagicMock()
    ctx.logger = MagicMock()
    ctx.logger.bind.return_value = ctx.logger
    ctx.get_enrichment.return_value = None
    ctx.resolve_zone.return_value = None
    return ctx


@pytest.fixture()
def plugin_dir(tmp_path: Path) -> Path:
    """Return a temporary directory to hold plugin files."""
    d = tmp_path / "plugins"
    d.mkdir()
    return d


@pytest.fixture()
def context() -> MagicMock:
    return _make_context()


@pytest.fixture()
def loader(plugin_dir: Path, context: MagicMock) -> PluginLoader:
    return PluginLoader(plugin_directory=plugin_dir, context=context)


def _write_plugin(plugin_dir: Path, filename: str, source: str) -> Path:
    """Write a plugin source file and return its path."""
    p = plugin_dir / filename
    p.write_text(source, encoding="utf-8")
    return p


def _make_spec(
    name: str = "test_plugin",
    *,
    file: str | None = None,
    module: str | None = None,
    class_name: str = "TestPlugin",
    config: dict[str, Any] | None = None,
    enabled: bool = True,
) -> PluginSpec:
    return PluginSpec(
        name=name,
        type="plugin",
        file=file,
        module=module,
        class_name=class_name,
        enabled=enabled,
        config=config or {},
    )


# ===========================================================================
# Loader tests
# ===========================================================================


class TestLoaderLoadFile:
    """Tests for PluginLoader.load() with file-based plugins."""

    @pytest.mark.asyncio
    async def test_load_valid_plugin(self, loader, plugin_dir):
        _write_plugin(plugin_dir, "valid.py", VALID_PLUGIN)
        spec = _make_spec(file="valid.py")
        stage = loader.load(spec)

        from rfid_middleware.pipeline.plugin_base import PluginStage
        assert isinstance(stage, PluginStage)
        assert stage.name == "test_plugin"

    @pytest.mark.asyncio
    async def test_load_plugin_with_config(self, loader, plugin_dir):
        _write_plugin(plugin_dir, "config_plugin.py", CONFIG_ACCESS_PLUGIN)
        spec = _make_spec(
            file="config_plugin.py",
            class_name="ConfigPlugin",
            config={"threshold": 42},
        )
        stage = loader.load(spec)
        assert stage._config["threshold"] == 42
        assert stage.threshold == 42

    @pytest.mark.asyncio
    async def test_load_plugin_with_context_access(self, loader, plugin_dir, context):
        _write_plugin(plugin_dir, "context_plugin.py", CONTEXT_ACCESS_PLUGIN)
        spec = _make_spec(file="context_plugin.py", class_name="ContextPlugin")
        stage = loader.load(spec)
        assert stage._context is context

    @pytest.mark.asyncio
    async def test_load_filtering_plugin(self, loader, plugin_dir):
        _write_plugin(plugin_dir, "filter.py", FILTERING_PLUGIN)
        spec = _make_spec(
            file="filter.py",
            class_name="FilterPlugin",
            config={"threshold": -40.0},
        )
        stage = loader.load(spec)
        assert stage._threshold == -40.0

    @pytest.mark.asyncio
    async def test_load_mutating_plugin(self, loader, plugin_dir):
        _write_plugin(plugin_dir, "mutate.py", MUTATING_PLUGIN)
        spec = _make_spec(file="mutate.py", class_name="MutatePlugin")
        stage = loader.load(spec)

        from rfid_middleware.pipeline.plugin_base import PluginStage
        assert isinstance(stage, PluginStage)

    @pytest.mark.asyncio
    async def test_load_start_stop_plugin(self, loader, plugin_dir):
        _write_plugin(plugin_dir, "lifecycle.py", START_STOP_PLUGIN)
        spec = _make_spec(file="lifecycle.py", class_name="LifecyclePlugin")
        stage = loader.load(spec)
        await stage.start()
        assert stage.__class__.started is True
        await stage.stop()
        assert stage.__class__.stopped is True

    def test_file_not_found(self, loader):
        spec = _make_spec(file="nonexistent.py")
        with pytest.raises(PluginLoadError) as exc_info:
            loader.load(spec)
        assert "not found" in exc_info.value.reason

    def test_syntax_error_in_plugin(self, loader, plugin_dir):
        _write_plugin(plugin_dir, "broken.py", SYNTAX_ERROR_PLUGIN)
        spec = _make_spec(file="broken.py")
        with pytest.raises(PluginLoadError) as exc_info:
            loader.load(spec)
        assert "error executing plugin file" in exc_info.value.reason
        assert exc_info.value.original_error is not None

    def test_class_not_found(self, loader, plugin_dir):
        _write_plugin(plugin_dir, "valid.py", VALID_PLUGIN)
        spec = _make_spec(file="valid.py", class_name="NonExistentClass")
        with pytest.raises(PluginLoadError) as exc_info:
            loader.load(spec)
        assert "not found" in exc_info.value.reason.lower()

    def test_not_a_subclass(self, loader, plugin_dir):
        _write_plugin(plugin_dir, "not_subclass.py", NOT_A_SUBCLASS_PLUGIN)
        spec = _make_spec(file="not_subclass.py", class_name="NotAPlugin")
        with pytest.raises(PluginLoadError) as exc_info:
            loader.load(spec)
        assert "subclass" in exc_info.value.reason.lower()

    def test_wrong_constructor_signature(self, loader, plugin_dir):
        _write_plugin(plugin_dir, "wrong_ctor.py", WRONG_CONSTRUCTOR_PLUGIN)
        spec = _make_spec(file="wrong_ctor.py", class_name="WrongCtorPlugin")
        with pytest.raises(PluginLoadError) as exc_info:
            loader.load(spec)
        assert "config" in exc_info.value.reason.lower()

    def test_constructor_raises(self, loader, plugin_dir):
        _write_plugin(plugin_dir, "raises.py", CONSTRUCTOR_RAISES_PLUGIN)
        spec = _make_spec(file="raises.py", class_name="RaisingPlugin")
        with pytest.raises(PluginLoadError) as exc_info:
            loader.load(spec)
        assert "constructor raised" in exc_info.value.reason.lower()
        assert isinstance(exc_info.value.original_error, ValueError)

    def test_abstract_process_not_implemented(self, loader, plugin_dir):
        _write_plugin(plugin_dir, "abstract.py", ABSTRACT_PROCESS_PLUGIN)
        spec = _make_spec(file="abstract.py", class_name="AbstractPlugin")
        with pytest.raises(PluginLoadError) as exc_info:
            loader.load(spec)
        assert "process" in exc_info.value.reason.lower()

    def test_name_set_from_spec(self, loader, plugin_dir):
        _write_plugin(plugin_dir, "valid.py", VALID_PLUGIN)
        spec = _make_spec(name="custom_name", file="valid.py")
        stage = loader.load(spec)
        assert stage.name == "custom_name"


class TestLoaderLoadModule:
    """Tests for PluginLoader.load() with module-based plugins."""

    def test_load_valid_module(self, loader):
        # Use an installed module we know exists
        spec = _make_spec(
            module="rfid_middleware.pipeline.plugin_base",
            class_name="PluginStage",
        )
        # PluginStage itself is abstract — should fail validation
        with pytest.raises(PluginLoadError) as exc_info:
            loader.load(spec)
        assert "abstract" in exc_info.value.reason.lower()

    def test_module_not_found(self, loader):
        spec = _make_spec(
            module="this.module.does.not.exist",
            class_name="SomeClass",
        )
        with pytest.raises(PluginLoadError) as exc_info:
            loader.load(spec)
        assert "could not import module" in exc_info.value.reason


# ===========================================================================
# load_all tests
# ===========================================================================


class TestLoadAll:
    def test_all_succeed(self, loader, plugin_dir):
        _write_plugin(plugin_dir, "a.py", VALID_PLUGIN)
        _write_plugin(plugin_dir, "b.py", VALID_PLUGIN)
        _write_plugin(plugin_dir, "c.py", VALID_PLUGIN)

        specs = [
            _make_spec(name="plugin_a", file="a.py"),
            _make_spec(name="plugin_b", file="b.py"),
            _make_spec(name="plugin_c", file="c.py"),
        ]
        successful, errors = loader.load_all(specs)
        assert len(successful) == 3
        assert len(errors) == 0
        names = [name for name, _ in successful]
        assert "plugin_a" in names
        assert "plugin_b" in names
        assert "plugin_c" in names

    def test_one_fails(self, loader, plugin_dir):
        _write_plugin(plugin_dir, "good1.py", VALID_PLUGIN)
        _write_plugin(plugin_dir, "bad.py", SYNTAX_ERROR_PLUGIN)
        _write_plugin(plugin_dir, "good2.py", VALID_PLUGIN)

        specs = [
            _make_spec(name="good1", file="good1.py"),
            _make_spec(name="bad", file="bad.py"),
            _make_spec(name="good2", file="good2.py"),
        ]
        successful, errors = loader.load_all(specs)
        assert len(successful) == 2
        assert len(errors) == 1
        assert errors[0].plugin_name == "bad"

    def test_disabled_plugin_skipped(self, loader, plugin_dir):
        _write_plugin(plugin_dir, "a.py", VALID_PLUGIN)
        _write_plugin(plugin_dir, "b.py", VALID_PLUGIN)

        specs = [
            _make_spec(name="enabled_plugin", file="a.py", enabled=True),
            _make_spec(name="disabled_plugin", file="b.py", enabled=False),
        ]
        successful, errors = loader.load_all(specs)
        assert len(successful) == 1
        assert len(errors) == 0
        assert successful[0][0] == "enabled_plugin"

    def test_all_disabled(self, loader, plugin_dir):
        _write_plugin(plugin_dir, "a.py", VALID_PLUGIN)
        specs = [_make_spec(name="p", file="a.py", enabled=False)]
        successful, errors = loader.load_all(specs)
        assert len(successful) == 0
        assert len(errors) == 0

    def test_all_fail(self, loader, plugin_dir):
        _write_plugin(plugin_dir, "bad1.py", SYNTAX_ERROR_PLUGIN)
        _write_plugin(plugin_dir, "bad2.py", SYNTAX_ERROR_PLUGIN)
        specs = [
            _make_spec(name="bad1", file="bad1.py"),
            _make_spec(name="bad2", file="bad2.py"),
        ]
        successful, errors = loader.load_all(specs)
        assert len(successful) == 0
        assert len(errors) == 2


# ===========================================================================
# scan_directory tests
# ===========================================================================


class TestScanDirectory:
    def test_finds_py_files_excludes_init(self, loader, plugin_dir):
        (plugin_dir / "alpha.py").write_text("# plugin", encoding="utf-8")
        (plugin_dir / "beta.py").write_text("# plugin", encoding="utf-8")
        (plugin_dir / "gamma.py").write_text("# plugin", encoding="utf-8")
        (plugin_dir / "__init__.py").write_text("", encoding="utf-8")

        found = loader.scan_directory()
        names = [p.name for p in found]
        assert len(names) == 3
        assert "__init__.py" not in names
        assert "alpha.py" in names
        assert "beta.py" in names
        assert "gamma.py" in names

    def test_excludes_underscore_prefix(self, loader, plugin_dir):
        (plugin_dir / "good.py").write_text("# plugin", encoding="utf-8")
        (plugin_dir / "_private.py").write_text("# helper", encoding="utf-8")
        (plugin_dir / "__helper.py").write_text("# helper", encoding="utf-8")

        found = loader.scan_directory()
        names = [p.name for p in found]
        assert len(names) == 1
        assert names[0] == "good.py"

    def test_excludes_non_py_files(self, loader, plugin_dir):
        (plugin_dir / "plugin.py").write_text("# plugin", encoding="utf-8")
        (plugin_dir / "readme.md").write_text("# docs", encoding="utf-8")
        (plugin_dir / "data.json").write_text("{}", encoding="utf-8")

        found = loader.scan_directory()
        assert len(found) == 1
        assert found[0].name == "plugin.py"

    def test_excludes_directories(self, loader, plugin_dir):
        (plugin_dir / "plugin.py").write_text("# plugin", encoding="utf-8")
        subdir = plugin_dir / "subpackage"
        subdir.mkdir()
        (subdir / "__init__.py").write_text("", encoding="utf-8")

        found = loader.scan_directory()
        assert len(found) == 1
        assert found[0].name == "plugin.py"

    def test_empty_directory(self, loader, plugin_dir):
        found = loader.scan_directory()
        assert found == []

    def test_nonexistent_directory(self, tmp_path, context):
        nonexistent = tmp_path / "no_such_dir"
        ldr = PluginLoader(plugin_directory=nonexistent, context=context)
        found = ldr.scan_directory()
        assert found == []


# ===========================================================================
# PluginSpec validation
# ===========================================================================


class TestPluginSpec:
    def test_file_only_valid(self):
        spec = PluginSpec(
            name="p", type="plugin", file="test.py", class_name="Test"
        )
        assert spec.file == "test.py"
        assert spec.module is None

    def test_module_only_valid(self):
        spec = PluginSpec(
            name="p", type="plugin", module="my.module", class_name="Test"
        )
        assert spec.module == "my.module"
        assert spec.file is None

    def test_both_file_and_module_raises(self):
        from pydantic import ValidationError
        with pytest.raises(ValidationError) as exc_info:
            PluginSpec(
                name="p",
                type="plugin",
                file="test.py",
                module="my.module",
                class_name="Test",
            )
        assert "only one" in str(exc_info.value).lower()

    def test_neither_file_nor_module_raises(self):
        from pydantic import ValidationError
        with pytest.raises(ValidationError) as exc_info:
            PluginSpec(
                name="p",
                type="plugin",
                class_name="Test",
            )
        assert "exactly one" in str(exc_info.value).lower()

    def test_default_config_is_empty_dict(self):
        spec = PluginSpec(
            name="p", type="plugin", file="test.py", class_name="Test"
        )
        assert spec.config == {}

    def test_enabled_defaults_to_true(self):
        spec = PluginSpec(
            name="p", type="plugin", file="test.py", class_name="Test"
        )
        assert spec.enabled is True

    def test_config_preserved(self):
        spec = PluginSpec(
            name="p",
            type="plugin",
            file="test.py",
            class_name="Test",
            config={"threshold": -55.0, "mode": "strict"},
        )
        assert spec.config["threshold"] == -55.0
        assert spec.config["mode"] == "strict"


# ===========================================================================
# PluginLoadError
# ===========================================================================


class TestPluginLoadError:
    def test_attributes(self):
        err = PluginLoadError("my_plugin", "bad class", original_error=ValueError("x"))
        assert err.plugin_name == "my_plugin"
        assert err.reason == "bad class"
        assert isinstance(err.original_error, ValueError)
        assert "my_plugin" in str(err)
        assert "bad class" in str(err)

    def test_repr(self):
        err = PluginLoadError("p", "reason")
        r = repr(err)
        assert "PluginLoadError" in r
        assert "p" in r
        assert "reason" in r

    def test_no_original_error(self):
        err = PluginLoadError("p", "reason")
        assert err.original_error is None
