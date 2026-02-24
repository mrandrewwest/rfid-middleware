"""Plugin discovery, loading, validation, and instantiation."""

from __future__ import annotations

import importlib
import importlib.util
import inspect
from pathlib import Path
from typing import Any

import structlog

from rfid_middleware.pipeline.context import PluginContext
from rfid_middleware.pipeline.plugin_base import PluginStage
from rfid_middleware.pipeline.plugins.exceptions import PluginLoadError
from rfid_middleware.pipeline.plugins.spec import PluginSpec

__all__ = ["PluginLoader", "PluginSpec"]


class PluginLoader:
    """Discovers, loads, validates, and instantiates pipeline plugins.

    File-based plugins are loaded from *plugin_directory* using
    :func:`importlib.util.spec_from_file_location` so they don't need to be
    installed as packages.  Installed-package plugins are imported via
    :func:`importlib.import_module`.

    In both cases every candidate class is validated against the
    :class:`~rfid_middleware.pipeline.plugin_base.PluginStage` interface
    before instantiation, giving clear error messages for common mistakes.
    """

    def __init__(
        self,
        plugin_directory: Path,
        context: PluginContext,
        logger: Any = None,
    ) -> None:
        self._plugin_directory = plugin_directory
        self._context = context
        self._logger = logger or structlog.get_logger(__name__)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def load(self, spec: PluginSpec) -> PluginStage:
        """Load, validate, and instantiate the plugin described by *spec*.

        Steps
        -----
        1. Resolve the Python module (from file or installed package).
        2. Locate *spec.class_name* on the module.
        3. Validate the class against the :class:`PluginStage` interface.
        4. Instantiate ``cls(config=spec.config, context=self._context)``.
        5. Assign *spec.name* as the stage name if the instance doesn't
           already carry one.

        Raises
        ------
        PluginLoadError
            On any failure in steps 1–4 with a human-readable *reason*.
        """
        # 1. Resolve the module.
        if spec.file is not None:
            module = self._load_from_file(spec)
        else:
            module = self._load_from_module(spec)

        # 2. Find the class.
        cls = getattr(module, spec.class_name, None)
        if cls is None:
            source = spec.file or spec.module
            raise PluginLoadError(
                plugin_name=spec.name,
                reason=(
                    f"class '{spec.class_name}' not found in '{source}'"
                ),
            )

        # 3. Validate the class.
        self._validate_class(spec.name, cls)

        # 4. Instantiate.
        try:
            instance: PluginStage = cls(config=spec.config, context=self._context)
        except Exception as exc:
            raise PluginLoadError(
                plugin_name=spec.name,
                reason=f"constructor raised {type(exc).__name__}: {exc}",
                original_error=exc,
            ) from exc

        # 5. Set name if the instance hasn't already been given one.
        if not instance.name:
            instance.name = spec.name

        self._logger.info(
            "plugin_loaded",
            name=spec.name,
            class_name=spec.class_name,
            source=spec.file or spec.module,
        )
        return instance

    def load_all(
        self, specs: list[PluginSpec]
    ) -> tuple[list[tuple[str, PluginStage]], list[PluginLoadError]]:
        """Load all enabled plugin specs, tolerating individual failures.

        Parameters
        ----------
        specs:
            Plugin specifications from the YAML pipeline config.

        Returns
        -------
        tuple[list[tuple[str, PluginStage]], list[PluginLoadError]]
            A 2-tuple of:
            - *successful*: ``(name, stage)`` pairs for every plugin that
              loaded without error.
            - *errors*: :class:`PluginLoadError` instances for every enabled
              plugin that failed.  These are also logged at ``error`` level.

        Disabled plugins (``enabled=False``) are silently skipped (logged at
        ``debug`` level) and appear in neither list.
        """
        successful: list[tuple[str, PluginStage]] = []
        errors: list[PluginLoadError] = []

        for spec in specs:
            if not spec.enabled:
                self._logger.debug("plugin_skipped_disabled", name=spec.name)
                continue

            try:
                stage = self.load(spec)
                successful.append((spec.name, stage))
            except PluginLoadError as exc:
                self._logger.error(
                    "plugin_load_failed",
                    name=exc.plugin_name,
                    reason=exc.reason,
                    original_error=(
                        str(exc.original_error) if exc.original_error else None
                    ),
                )
                errors.append(exc)

        return successful, errors

    def scan_directory(self) -> list[Path]:
        """Return all importable ``.py`` files in the plugin directory.

        Excluded:
        - Files whose name starts with ``_`` (catches ``__init__.py``,
          ``__pycache__``, and private helpers).
        - Non-``.py`` entries (directories, ``.pyc`` files, etc.).

        Returns an empty list if the directory does not exist, logging at
        ``debug`` level rather than raising.
        """
        if not self._plugin_directory.exists():
            self._logger.debug(
                "plugin_directory_not_found",
                directory=str(self._plugin_directory),
            )
            return []

        found: list[Path] = []
        for path in sorted(self._plugin_directory.iterdir()):
            if not path.is_file():
                continue
            if path.suffix != ".py":
                continue
            if path.name.startswith("_"):
                continue
            found.append(path)

        self._logger.info(
            "plugin_directory_scanned",
            directory=str(self._plugin_directory),
            count=len(found),
            files=[p.name for p in found],
        )
        return found

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _load_from_file(self, spec: PluginSpec) -> Any:
        """Import a plugin module from a file path."""
        assert spec.file is not None  # guarded by model_validator
        full_path = self._plugin_directory / spec.file

        if not full_path.exists():
            raise PluginLoadError(
                plugin_name=spec.name,
                reason=f"plugin file not found: {full_path}",
            )

        # Use a namespace that won't collide with stdlib or installed packages.
        stem = full_path.stem.replace("-", "_")
        module_name = f"rfid_plugin_{stem}"

        mod_spec = importlib.util.spec_from_file_location(module_name, full_path)
        if mod_spec is None or mod_spec.loader is None:
            raise PluginLoadError(
                plugin_name=spec.name,
                reason=f"could not create module spec for '{full_path}'",
            )

        module = importlib.util.module_from_spec(mod_spec)
        try:
            mod_spec.loader.exec_module(module)  # type: ignore[union-attr]
        except Exception as exc:
            raise PluginLoadError(
                plugin_name=spec.name,
                reason=f"error executing plugin file '{full_path}': {exc}",
                original_error=exc,
            ) from exc

        return module

    def _load_from_module(self, spec: PluginSpec) -> Any:
        """Import a plugin module by dotted Python path."""
        assert spec.module is not None  # guarded by model_validator
        try:
            return importlib.import_module(spec.module)
        except ImportError as exc:
            raise PluginLoadError(
                plugin_name=spec.name,
                reason=f"could not import module '{spec.module}': {exc}",
                original_error=exc,
            ) from exc

    def _validate_class(self, plugin_name: str, cls: Any) -> None:
        """Run all interface checks on *cls*.  Raise :class:`PluginLoadError`."""
        if not inspect.isclass(cls):
            raise PluginLoadError(
                plugin_name=plugin_name,
                reason=f"'{cls}' is not a class",
            )

        if not issubclass(cls, PluginStage):
            raise PluginLoadError(
                plugin_name=plugin_name,
                reason=(
                    f"'{cls.__name__}' must be a subclass of PluginStage "
                    f"(MRO: {[c.__name__ for c in cls.__mro__]})"
                ),
            )

        if cls is PluginStage:
            raise PluginLoadError(
                plugin_name=plugin_name,
                reason="class must not be PluginStage itself — it is abstract",
            )

        abstract_methods = getattr(cls, "__abstractmethods__", frozenset())
        if "process" in abstract_methods:
            raise PluginLoadError(
                plugin_name=plugin_name,
                reason=(
                    f"'{cls.__name__}' has not implemented the abstract "
                    f"'process' method"
                ),
            )

        self._validate_constructor_signature(plugin_name, cls)

    def _validate_constructor_signature(
        self, plugin_name: str, cls: Any
    ) -> None:
        """Check that ``__init__`` accepts ``(config, context)`` as the first
        two positional parameters after *self*."""
        try:
            sig = inspect.signature(cls.__init__)
        except (ValueError, TypeError) as exc:
            raise PluginLoadError(
                plugin_name=plugin_name,
                reason=f"could not inspect constructor signature: {exc}",
                original_error=exc,
            ) from exc

        # Collect positional (or positional-or-keyword) params, skip 'self'.
        positional = [
            p
            for p in sig.parameters.values()
            if p.name != "self"
            and p.kind
            in (
                inspect.Parameter.POSITIONAL_ONLY,
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
            )
        ]

        if len(positional) < 2:
            raise PluginLoadError(
                plugin_name=plugin_name,
                reason=(
                    f"'{cls.__name__}.__init__' must accept at least two "
                    f"positional parameters (config, context); "
                    f"found: {[p.name for p in positional]}"
                ),
            )

        if positional[0].name != "config":
            raise PluginLoadError(
                plugin_name=plugin_name,
                reason=(
                    f"'{cls.__name__}.__init__' first positional parameter "
                    f"must be named 'config', got '{positional[0].name}'"
                ),
            )

        if positional[1].name != "context":
            raise PluginLoadError(
                plugin_name=plugin_name,
                reason=(
                    f"'{cls.__name__}.__init__' second positional parameter "
                    f"must be named 'context', got '{positional[1].name}'"
                ),
            )
