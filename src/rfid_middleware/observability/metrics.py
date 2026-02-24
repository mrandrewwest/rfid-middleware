"""Prometheus metrics definitions."""

from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

# MQTT ingest metrics
mqtt_messages_received_total = Counter(
    "mqtt_messages_received_total",
    "Total MQTT messages received from all readers",
    ["reader_name"],
)

tag_reads_ingested_total = Counter(
    "tag_reads_ingested_total",
    "Total individual tag reads ingested across all readers",
    ["reader_name"],
)

mqtt_parse_errors_total = Counter(
    "mqtt_parse_errors_total",
    "Total MQTT message parse or validation failures",
)

mqtt_connected = Gauge(
    "mqtt_connected",
    "Whether the MQTT subscriber is currently connected to the broker (1=connected, 0=disconnected)",
)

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

# Deduplication stage metrics
dedup_reads_received_total = Counter(
    "dedup_reads_received_total",
    "Total tag read events received by the deduplication stage",
)

dedup_reads_passed_total = Counter(
    "dedup_reads_passed_total",
    "Total tag read events passed through (not suppressed) by deduplication",
)

dedup_reads_suppressed_total = Counter(
    "dedup_reads_suppressed_total",
    "Total tag read events suppressed as duplicates",
)

dedup_active_keys = Gauge(
    "dedup_active_keys",
    "Current number of tracked deduplication keys in the state window",
)

dedup_prune_cycles_total = Counter(
    "dedup_prune_cycles_total",
    "Total number of deduplication state prune cycles completed",
)

# Filtering stage metrics
filter_reads_received_total = Counter(
    "filter_reads_received_total",
    "Total tag read events received by the filtering stage",
)

filter_reads_passed_total = Counter(
    "filter_reads_passed_total",
    "Total tag read events passed through by the filtering stage",
)

filter_reads_filtered_total = Counter(
    "filter_reads_filtered_total",
    "Total tag read events discarded by the filtering stage",
    ["rule_name"],
)

# Enrichment stage metrics
enrichment_reads_received_total = Counter(
    "enrichment_reads_received_total",
    "Total tag read events received by the enrichment stage",
)

enrichment_reads_enriched_total = Counter(
    "enrichment_reads_enriched_total",
    "Total tag read events successfully enriched with item master data",
)

enrichment_reads_not_found_total = Counter(
    "enrichment_reads_not_found_total",
    "Total tag read events where EPC was not found in the item master cache",
)

enrichment_reads_filtered_total = Counter(
    "enrichment_reads_filtered_total",
    "Total tag read events dropped because EPC was not found and unknown_epc_action=filter",
)

enrichment_cache_size = Gauge(
    "enrichment_cache_size",
    "Current number of entries in the enrichment item master cache",
)

enrichment_cache_refresh_seconds = Histogram(
    "enrichment_cache_refresh_seconds",
    "Time taken to refresh the enrichment item master cache from the database",
    buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0],
)

# Database writer stage metrics
db_writer_received_total = Counter(
    "db_writer_received_total",
    "Total tag read events accepted into the database writer buffer",
)

db_writer_written_total = Counter(
    "db_writer_written_total",
    "Total tag read events successfully written to the database",
)

db_writer_dropped_total = Counter(
    "db_writer_dropped_total",
    "Total tag read events dropped after all retry attempts failed",
)

db_writer_batches_total = Counter(
    "db_writer_batches_total",
    "Total database write batches by outcome",
    ["status"],
)

db_writer_retries_total = Counter(
    "db_writer_retries_total",
    "Total retry attempts made for failed database write batches",
)

db_writer_buffer_size = Gauge(
    "db_writer_buffer_size",
    "Current number of events waiting in the database writer buffer",
)

db_writer_buffer_utilization = Gauge(
    "db_writer_buffer_utilization",
    "Database writer buffer utilization as a fraction of max capacity (0.0 to 1.0)",
)

db_writer_backpressure_total = Counter(
    "db_writer_backpressure_total",
    "Total back-pressure events where process() found the buffer full",
)

db_writer_flush_duration_seconds = Histogram(
    "db_writer_flush_duration_seconds",
    "Time taken to write a batch to the database, including any retry delays",
    buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0],
)

db_writer_batch_size = Histogram(
    "db_writer_batch_size",
    "Number of events in each database write batch",
    buckets=[1, 5, 10, 25, 50, 100, 200, 500, 1000],
)

# Data retention metrics
retention_last_run_timestamp = Gauge(
    "retention_last_run_timestamp",
    "Unix timestamp of the last successful data retention run",
)

retention_runs_total = Counter(
    "retention_runs_total",
    "Total number of data retention runs by outcome",
    ["status"],
)

retention_purged_total = Counter(
    "retention_purged_total",
    "Approximate number of records purged by data retention, labeled by table",
    ["table"],
)

# Per-stage pipeline metrics
pipeline_stage_process_seconds = Histogram(
    "pipeline_stage_process_seconds",
    "Time spent inside a single pipeline stage's process() call, labeled by stage name",
    ["stage"],
    buckets=[0.0001, 0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0],
)

pipeline_plugin_errors_total = Counter(
    "pipeline_plugin_errors_total",
    "Total unhandled exceptions raised by plugin stages during process()",
    ["stage"],
)

# Per-plugin pipeline metrics (updated by the engine's per-stage instrumentation)
plugin_events_processed_total = Counter(
    "plugin_events_processed_total",
    "Total tag read events received by a plugin stage",
    ["plugin_name"],
)

plugin_events_passed_total = Counter(
    "plugin_events_passed_total",
    "Total tag read events passed through by a plugin stage",
    ["plugin_name"],
)

plugin_events_filtered_total = Counter(
    "plugin_events_filtered_total",
    "Total tag read events filtered (dropped) by a plugin stage",
    ["plugin_name"],
)

plugin_errors_total = Counter(
    "plugin_errors_total",
    "Total errors raised by a plugin stage during process()",
    ["plugin_name"],
)

plugin_process_duration_seconds = Histogram(
    "plugin_process_duration_seconds",
    "Time spent inside a plugin stage's process() call",
    ["plugin_name"],
    buckets=[0.0001, 0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0],
)
