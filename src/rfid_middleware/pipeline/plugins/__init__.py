"""Plugin discovery, loading, and validation for user-defined pipeline stages.

All submodule imports are deferred via ``__getattr__`` to prevent a circular
import that arises when ``config/settings.py`` imports ``PluginSpec``:

    settings.py
      -> pipeline.plugins.spec          (parent pkg __init__ runs first)
      -> pipeline.plugins.__init__
      -> pipeline.plugins.loader        (would be eager without lazy loading)
      -> pipeline.context
      -> config.settings                (circular!)

``spec.py`` has no ``rfid_middleware`` imports, so it is safe as a direct
import target once this ``__init__.py`` performs no problematic eager loads.
"""

from __future__ import annotations

__all__ = [
    "PluginInfo",
    "PluginLoadError",
    "PluginLoader",
    "PluginRegistry",
    "PluginSpec",
]


def __getattr__(name: str):  # noqa: ANN001, ANN202
    if name == "PluginLoadError":
        from rfid_middleware.pipeline.plugins.exceptions import PluginLoadError
        return PluginLoadError
    if name == "PluginLoader":
        from rfid_middleware.pipeline.plugins.loader import PluginLoader
        return PluginLoader
    if name == "PluginInfo":
        from rfid_middleware.pipeline.plugins.registry import PluginInfo
        return PluginInfo
    if name == "PluginRegistry":
        from rfid_middleware.pipeline.plugins.registry import PluginRegistry
        return PluginRegistry
    if name == "PluginSpec":
        from rfid_middleware.pipeline.plugins.spec import PluginSpec
        return PluginSpec
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
