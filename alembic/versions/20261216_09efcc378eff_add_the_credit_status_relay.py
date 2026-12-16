"""add the credit status relay

T16 stage 6. `resend_requested_at` records a `billing-admin resend-status` request until the
relay sends the transition again. It is separate from `published_at`, which keeps the first
publication (P9).

`credit_status_transition_due_index` is partial: it holds only the rows the relay still has to
send, so the poll it makes every few seconds stays small however long the history grows.
Autogenerate does not compare an index's WHERE clause, so `alembic check` would not notice a
change to it.

The downgrade drops both, and with them any resend that was requested and not yet sent.

Revision ID: 09efcc378eff
Revises: 9d9cb07fb533
Create Date: 2026-12-16
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "09efcc378eff"
down_revision: str | None = "9d9cb07fb533"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "credit_status_transition",
        sa.Column("resend_requested_at", sa.TIMESTAMP(timezone=True), nullable=True),
    )
    op.create_index(
        "credit_status_transition_due_index",
        "credit_status_transition",
        ["recorded_at"],
        unique=False,
        postgresql_where=sa.text("published_at IS NULL OR resend_requested_at IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index(
        "credit_status_transition_due_index",
        table_name="credit_status_transition",
        postgresql_where=sa.text("published_at IS NULL OR resend_requested_at IS NOT NULL"),
    )
    op.drop_column("credit_status_transition", "resend_requested_at")
