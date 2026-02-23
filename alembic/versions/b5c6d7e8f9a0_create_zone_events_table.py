"""create zone_events table

Revision ID: b5c6d7e8f9a0
Revises: a4b8c2d1f9e3
Create Date: 2025-01-01 00:00:00.000000

Creates the ``zone_events`` table as a TimescaleDB hypertable partitioned on
``timestamp`` (1-hour chunks).  Stores zone entry / exit / transition events
emitted by the aggregation pipeline stage.
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers
revision = "b5c6d7e8f9a0"
down_revision = "a4b8c2d1f9e3"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "zone_events",
        sa.Column(
            "id",
            sa.Uuid(),
            server_default=sa.text("gen_random_uuid()"),
            nullable=False,
        ),
        sa.Column("event_type", sa.String(length=32), nullable=False),
        sa.Column("epc", sa.String(length=64), nullable=False),
        sa.Column("zone", sa.String(length=128), nullable=True),
        sa.Column("from_zone", sa.String(length=128), nullable=True),
        sa.Column("to_zone", sa.String(length=128), nullable=True),
        sa.Column("dwell_seconds", sa.Float(), nullable=True),
        sa.Column("read_count", sa.Integer(), nullable=True),
        sa.Column("rssi", sa.Float(), nullable=True),
        sa.Column("reader_name", sa.String(length=128), nullable=True),
        sa.Column("antenna_port", sa.Integer(), nullable=True),
        sa.Column("enrichment_data", postgresql.JSONB(), nullable=True),
        sa.Column("timestamp", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id"),
    )

    # Convert to a TimescaleDB hypertable on the timestamp column.
    op.execute(
        "SELECT create_hypertable('zone_events', 'timestamp', if_not_exists => TRUE)"
    )
    op.execute(
        "SELECT set_chunk_time_interval('zone_events', INTERVAL '1 hour')"
    )

    # Indexes for the common query patterns.
    op.create_index("ix_zone_events_event_type", "zone_events", ["event_type"])
    op.create_index("ix_zone_events_epc", "zone_events", ["epc"])
    op.create_index("ix_zone_events_zone", "zone_events", ["zone"])
    op.create_index(
        "ix_zone_events_timestamp",
        "zone_events",
        ["timestamp"],
    )
    op.create_index(
        "ix_zone_events_epc_timestamp",
        "zone_events",
        ["epc", "timestamp"],
    )


def downgrade() -> None:
    op.drop_index("ix_zone_events_epc_timestamp", table_name="zone_events")
    op.drop_index("ix_zone_events_timestamp", table_name="zone_events")
    op.drop_index("ix_zone_events_zone", table_name="zone_events")
    op.drop_index("ix_zone_events_epc", table_name="zone_events")
    op.drop_index("ix_zone_events_event_type", table_name="zone_events")
    op.drop_table("zone_events")
