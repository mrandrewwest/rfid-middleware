"""PluginSpec — Pydantic model describing a single plugin stage declaration.

Separated from ``loader.py`` so that ``config/settings.py`` can import
``PluginSpec`` for the ``PluginSettings.stages`` field without creating a
circular dependency:

    settings.py → loader.py → context.py → settings.py  (circular ✗)
    settings.py → spec.py                               (safe ✓)
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field, model_validator


class PluginSpec(BaseModel):
    """Describes a plugin stage as declared in the YAML plugin config.

    Exactly one of *module* or *file* must be provided:

    - ``module`` — dotted Python import path for an installed package plugin,
      e.g. ``"my_plugins.custom_filter"``.
    - ``file`` — path relative to the configured plugin directory for a
      file-based plugin, e.g. ``"custom_filter.py"``.

    Example YAML block::

        plugins:
          stages:
            - name: my_filter
              type: plugin
              file: custom_filter.py
              class_name: CustomFilter
              config:
                threshold: -55.0
    """

    name: str
    type: str  # must be "plugin" to distinguish from built-in stage types
    module: str | None = None
    file: str | None = None
    class_name: str
    enabled: bool = True
    config: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _validate_source(self) -> PluginSpec:
        """Enforce that exactly one of *module* or *file* is provided."""
        has_module = self.module is not None
        has_file = self.file is not None
        if has_module and has_file:
            raise ValueError(
                "only one of 'module' or 'file' may be set, not both"
            )
        if not has_module and not has_file:
            raise ValueError("exactly one of 'module' or 'file' must be set")
        return self
