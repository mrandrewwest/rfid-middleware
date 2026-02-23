"""Create tag_read_records hypertable

Revision ID: a4b8c2d1f9e3
Revises: 3e8a7f2d91c0
Create Date: 2026-02-22 00:00:00.000000

"""

from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "a4b8c2d1f9e3"
down_revision: Union[str, None] = "3e8a7f2d91c0"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "tag_read_records",
        sa.Column(
            "id",
            sa.Uuid(),
            server_default=sa.text("gen_random_uuid()"),
            nullable=False,
        ),
        sa.Column("epc", sa.String(64), nullable=False),
        sa.Column("tid", sa.String(64), nullable=True),
        sa.Column("reader_name", sa.String(128), nullable=False),
        sa.Column("antenna_port", sa.Integer(), nullable=False),
        sa.Column("rssi", sa.Float(), nullable=False),
        sa.Column("phase_angle", sa.Float(), nullable=True),
        sa.Column("frequency", sa.Float(), nullable=True),
        # Reader-reported event time — hypertable partition dimension
        sa.Column("read_timestamp", sa.DateTime(timezone=True), nullable=False),
        # Aggregation stage zone mapping — nullable because not all reads map to a zone
        sa.Column("zone", sa.String(128), nullable=True),
        # Denormalised enrichment fields for fast queries without joins
        sa.Column("sku", sa.String(128), nullable=True),
        sa.Column("product_name", sa.String(256), nullable=True),
        sa.Column("category", sa.String(128), nullable=True),
        sa.Column("enrichment_data", postgresql.JSONB(), nullable=True),
        # Pipeline processing timestamp — server-side default
        sa.Column(
            "pipeline_timestamp",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.PrimaryKeyConstraint("id"),
    )

    # Individual column indexes
    op.create_index("ix_tag_read_records_epc", "tag_read_records", ["epc"])
    op.create_index("ix_tag_read_records_reader_name", "tag_read_records", ["reader_name"])
    op.create_index("ix_tag_read_records_zone", "tag_read_records", ["zone"])
    # Explicit read_timestamp index (TimescaleDB also maintains one internally on
    # the hypertable dimension, but we declare it on the parent table so the
    # query planner and Alembic both see it)
    op.create_index(
        "ix_tag_read_records_read_timestamp", "tag_read_records", ["read_timestamp"]
    )
    # Composite index for EPC history queries: filter by epc, ordered by time
    op.create_index(
        "ix_tag_read_records_epc_read_timestamp",
        "tag_read_records",
        ["epc", "read_timestamp"],
    )

    # Convert to a TimescaleDB hypertable partitioned on read_timestamp.
    # 1-hour chunks are appropriate for RFID workloads where reads typically
    # arrive at hundreds–thousands per second and recent data is queried most.
    op.execute(
        "SELECT create_hypertable('tag_read_records', 'read_timestamp',"
        " if_not_exists => TRUE)"
    )
    op.execute(
        "SELECT set_chunk_time_interval('tag_read_records', INTERVAL '1 hour')"
    )


def downgrade() -> None:
    # Dropping the table also removes the hypertable and all its chunks.
    op.drop_index("ix_tag_read_records_epc_read_timestamp", table_name="tag_read_records")
    op.drop_index("ix_tag_read_records_read_timestamp", table_name="tag_read_records")
    op.drop_index("ix_tag_read_records_zone", table_name="tag_read_records")
    op.drop_index("ix_tag_read_records_reader_name", table_name="tag_read_records")
    op.drop_index("ix_tag_read_records_epc", table_name="tag_read_records")
    op.drop_table("tag_read_records")
