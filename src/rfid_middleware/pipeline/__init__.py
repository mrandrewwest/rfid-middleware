"""Processing pipeline — configurable chain-of-responsibility for tag read events."""

from __future__ import annotations

from rfid_middleware.pipeline.base import PipelineStage, TagReadEvent
from rfid_middleware.pipeline.plugin_base import PluginStage

# PluginContext is provided via lazy __getattr__ to prevent a circular import:
#   config.settings
#     -> pipeline.plugins.spec   (parent package init triggers)
#     -> pipeline.__init__
#     -> pipeline.context
#     -> config.settings          (circular!)
#
# Using __getattr__ defers the context.py import until the first time a caller
# does `from rfid_middleware.pipeline import PluginContext` or accesses the
# attribute directly — by which point settings.py is fully initialised.

__all__ = [
    "PipelineStage",
    "PluginContext",
    "PluginStage",
    "TagReadEvent",
]


def __getattr__(name: str):  # noqa: ANN001, ANN202
    if name == "PluginContext":
        from rfid_middleware.pipeline.context import PluginContext  # lazy
        return PluginContext
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
