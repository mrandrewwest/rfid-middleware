"""Create item_master table

Revision ID: 3e8a7f2d91c0
Revises:
Create Date: 2026-02-22 00:00:00.000000

"""

from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "3e8a7f2d91c0"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "item_master",
        sa.Column(
            "id",
            sa.Uuid(),
            server_default=sa.text("gen_random_uuid()"),
            nullable=False,
        ),
        sa.Column("epc", sa.String(64), nullable=False),
        sa.Column("tid", sa.String(64), nullable=True),
        sa.Column("sku", sa.String(128), nullable=True),
        sa.Column("product_name", sa.String(256), nullable=True),
        sa.Column("category", sa.String(128), nullable=True),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column("location", sa.String(128), nullable=True),
        sa.Column("owner", sa.String(128), nullable=True),
        sa.Column(
            "metadata",
            postgresql.JSONB(),
            nullable=True,
            server_default=sa.text("'{}'"),
        ),
        sa.Column(
            "is_active",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("true"),
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    # Unique index on epc (also serves as the lookup key for ON CONFLICT)
    op.create_index("ix_item_master_epc", "item_master", ["epc"], unique=True)
    # Regular indexes for common filter/group-by columns
    op.create_index("ix_item_master_sku", "item_master", ["sku"])
    op.create_index("ix_item_master_category", "item_master", ["category"])


def downgrade() -> None:
    op.drop_index("ix_item_master_category", table_name="item_master")
    op.drop_index("ix_item_master_sku", table_name="item_master")
    op.drop_index("ix_item_master_epc", table_name="item_master")
    op.drop_table("item_master")
