"""Exceptions raised by the plugin loader."""

from __future__ import annotations


class PluginLoadError(Exception):
    """Raised when a plugin cannot be discovered, loaded, or validated.

    Carries structured context so callers can log or surface specific
    diagnostic information without parsing the exception message string.
    """

    def __init__(
        self,
        plugin_name: str,
        reason: str,
        original_error: Exception | None = None,
    ) -> None:
        super().__init__(f"Plugin '{plugin_name}' failed to load: {reason}")
        self.plugin_name = plugin_name
        self.reason = reason
        self.original_error = original_error

    def __repr__(self) -> str:
        return (
            f"PluginLoadError(plugin_name={self.plugin_name!r}, "
            f"reason={self.reason!r})"
        )
