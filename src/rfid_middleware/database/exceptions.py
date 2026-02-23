"""Domain-specific exceptions for the database layer."""

from __future__ import annotations


class DuplicateEpcError(Exception):
    """Raised when attempting to insert an EPC that already exists in item_master."""

    def __init__(self, epc: str) -> None:
        self.epc = epc
        super().__init__(f"EPC already exists in item_master: {epc!r}")


class WriteError(Exception):
    """Raised when a bulk write to tag_read_records fails.

    Carries the original database exception and the number of records that
    could not be written so the caller can implement retry or dead-letter logic.
    """

    def __init__(self, message: str, original: Exception, record_count: int) -> None:
        self.original = original
        self.record_count = record_count
        super().__init__(f"{message}: {record_count} records failed ({original})")
