"""SQLAlchemy ORM models for RFID middleware."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import DateTime, Float, Integer, String, func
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
