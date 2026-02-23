"""SQLAlchemy ORM models for RFID middleware."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import Boolean, DateTime, Float, Index, Integer, String, Text, Uuid, func, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class TagRead(Base):
    """Raw tag read event stored in TimescaleDB."""

    __tablename__ = "tag_reads"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    epc: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    tid: Mapped[str | None] = mapped_column(String(128), nullable=True)
    antenna_port: Mapped[int] = mapped_column(Integer, default=1)
    rssi: Mapped[float] = mapped_column(Float, default=0.0)
    phase_angle: Mapped[float | None] = mapped_column(Float, nullable=True)
    frequency: Mapped[float | None] = mapped_column(Float, nullable=True)
    reader_name: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    read_time: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class Reader(Base):
    """Registered RFID reader."""

    __tablename__ = "readers"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(128), unique=True, nullable=False)
    host: Mapped[str] = mapped_column(String(256), nullable=False)
    port: Mapped[int] = mapped_column(Integer, default=14150)
    preset: Mapped[str] = mapped_column(String(64), default="max_throughput")
    is_active: Mapped[bool] = mapped_column(default=True)
    last_seen: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class ItemMaster(Base):
    """Reference data linking EPC codes to business context (product, location, owner)."""

    __tablename__ = "item_master"

    id: Mapped[uuid.UUID] = mapped_column(
        Uuid, primary_key=True, server_default=text("gen_random_uuid()")
    )
    epc: Mapped[str] = mapped_column(String(64), unique=True, nullable=False, index=True)
    tid: Mapped[str | None] = mapped_column(String(64), nullable=True)
    sku: Mapped[str | None] = mapped_column(String(128), nullable=True, index=True)
    product_name: Mapped[str | None] = mapped_column(String(256), nullable=True)
    category: Mapped[str | None] = mapped_column(String(128), nullable=True, index=True)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    location: Mapped[str | None] = mapped_column(String(128), nullable=True)
    owner: Mapped[str | None] = mapped_column(String(128), nullable=True)
    metadata_: Mapped[dict[str, Any] | None] = mapped_column(
        "metadata", JSONB, nullable=True, server_default=text("'{}'")
    )
    is_active: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default=text("true")
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )

    def __repr__(self) -> str:
        return f"<ItemMaster epc={self.epc!r} sku={self.sku!r} product_name={self.product_name!r}>"


class TagReadRecord(Base):
    """Processed tag read event persisted to TimescaleDB.

    This table is converted to a TimescaleDB hypertable partitioned on
    ``read_timestamp`` (1-hour chunks) after creation — see the corresponding
    Alembic migration for the ``create_hypertable`` call.

    Denormalised fields (sku, product_name, category, enrichment_data) are
    copied from the enrichment stage so zone/EPC history queries avoid joins
    into item_master at query time.
    """

    __tablename__ = "tag_read_records"
    __table_args__ = (
        # Composite index for tag history queries: filter by epc, order by time
        Index("ix_tag_read_records_epc_read_timestamp", "epc", "read_timestamp"),
        # Explicit read_timestamp index (TimescaleDB also creates one internally
        # on the hypertable dimension, but we declare it explicitly so Alembic
        # and the query planner are both aware of it on the parent table)
        Index("ix_tag_read_records_read_timestamp", "read_timestamp"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        Uuid, primary_key=True, server_default=text("gen_random_uuid()")
    )
    epc: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    tid: Mapped[str | None] = mapped_column(String(64), nullable=True)
    reader_name: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    antenna_port: Mapped[int] = mapped_column(Integer, nullable=False)
    rssi: Mapped[float] = mapped_column(Float, nullable=False)
    phase_angle: Mapped[float | None] = mapped_column(Float, nullable=True)
    frequency: Mapped[float | None] = mapped_column(Float, nullable=True)
    # Reader-reported event time — primary dimension for the TimescaleDB hypertable
    read_timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    # Populated by the aggregation stage when a zone mapping is available
    zone: Mapped[str | None] = mapped_column(String(128), nullable=True, index=True)
    # Denormalised enrichment fields for fast zone/EPC history queries
    sku: Mapped[str | None] = mapped_column(String(128), nullable=True)
    product_name: Mapped[str | None] = mapped_column(String(256), nullable=True)
    category: Mapped[str | None] = mapped_column(String(128), nullable=True)
    enrichment_data: Mapped[dict[str, Any] | None] = mapped_column(JSONB, nullable=True)
    # When the middleware processed this read — useful for pipeline latency monitoring
    pipeline_timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    def __repr__(self) -> str:
        return (
            f"<TagReadRecord epc={self.epc!r} reader={self.reader_name!r}"
            f" ts={self.read_timestamp!r}>"
        )


class ZoneEventRecord(Base):
    """A single zone entry / exit / transition event persisted by the aggregation stage.

    Stored in a TimescaleDB hypertable partitioned on ``timestamp`` (1-hour chunks)
    for efficient time-range queries.  Indexes on ``epc`` and ``zone`` support the
    tag-history and zone-event-history query patterns.
    """

    __tablename__ = "zone_events"
    __table_args__ = (
        # Composite index for tag zone-history queries (filter by epc, order by time)
        Index("ix_zone_events_epc_timestamp", "epc", "timestamp"),
        # Explicit timestamp index for the hypertable dimension
        Index("ix_zone_events_timestamp", "timestamp"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        Uuid, primary_key=True, server_default=text("gen_random_uuid()")
    )
    # "zone_entry", "zone_exit", or "zone_transition"
    event_type: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    epc: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    # The zone this event is associated with (None for transition events)
    zone: Mapped[str | None] = mapped_column(String(128), nullable=True, index=True)
    from_zone: Mapped[str | None] = mapped_column(String(128), nullable=True)
    to_zone: Mapped[str | None] = mapped_column(String(128), nullable=True)
    dwell_seconds: Mapped[float | None] = mapped_column(Float, nullable=True)
    read_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    rssi: Mapped[float | None] = mapped_column(Float, nullable=True)
    reader_name: Mapped[str | None] = mapped_column(String(128), nullable=True)
    antenna_port: Mapped[int | None] = mapped_column(Integer, nullable=True)
    enrichment_data: Mapped[dict[str, Any] | None] = mapped_column(JSONB, nullable=True)
    # Reader-reported event timestamp — primary hypertable dimension (1-hour chunks)
    timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    def __repr__(self) -> str:
        return (
            f"<ZoneEventRecord type={self.event_type!r} epc={self.epc!r}"
            f" zone={self.zone!r} ts={self.timestamp!r}>"
        )
