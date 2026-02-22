"""Prometheus metrics definitions."""

from __future__ import annotations

from prometheus_client import Counter, Histogram

# Tag read metrics
tag_reads_total = Counter(
    "rfid_tag_reads_total",
    "Total number of tag read events ingested",
    ["reader_name"],
)

tag_reads_processed = Counter(
    "rfid_tag_reads_processed_total",
    "Total number of tag read events after pipeline processing",
)

# Pipeline metrics
pipeline_duration_seconds = Histogram(
    "rfid_pipeline_duration_seconds",
    "Time spent processing a batch through the pipeline",
    buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0],
)

# Database metrics
db_write_duration_seconds = Histogram(
    "rfid_db_write_duration_seconds",
    "Time spent writing a batch to the database",
    buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0],
)
