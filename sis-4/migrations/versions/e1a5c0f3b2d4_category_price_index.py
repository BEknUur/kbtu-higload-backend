"""category + price index from SIS-3

Revision ID: e1a5c0f3b2d4
Revises: d847fa8479bb
Create Date: 2026-12-04 19:10:00
"""
from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "e1a5c0f3b2d4"
down_revision: str | None = "d847fa8479bb"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    with op.get_context().autocommit_block():
        op.create_index(
            "products_category_price", "products", ["category_id", "price"],
            postgresql_where=sa.text("status = 'active'"), postgresql_concurrently=True,
        )


def downgrade() -> None:
    with op.get_context().autocommit_block():
        op.drop_index("products_category_price", table_name="products", postgresql_concurrently=True)
