"""add credit status transitions

T16 stage 3. `credit_status_transition` is the outbox of ADR 0002: one row per change of a
workspace's credit status, written in the transaction that caused it, with `published_at` empty
until the relay sends it. The latest row for a workspace is its current status.

Also rebuilds `credit_ledger_workspace_recorded_index` to cover `credits`, so the balance read
that `settle_credit_status` makes on every debit is an index-only scan. Autogenerate does not
compare INCLUDE columns, so this part is written by hand, and `alembic check` would not notice it
missing. Not CONCURRENTLY, like every index before it: the rebuild blocks writes to the ledger
while it runs, so the ingester's inserts wait rather than fail.

The enum is created and dropped by hand, for the reason given in 0b4b174175ad.

The downgrade is real. It discards every recorded transition, published or not.

Revision ID: 9d9cb07fb533
Revises: 11734855caf5
Create Date: 2026-12-08
"""

from collections.abc import Sequence

import sqlalchemy as sa

# SQLModel maps str to AutoString, which autogenerate writes into revisions without importing.
# The submodule is named explicitly because sqlmodel/__init__.py does not re-export `sql`.
import sqlmodel.sql.sqltypes
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "9d9cb07fb533"
down_revision: str | None = "11734855caf5"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

# Spelled out rather than imported from credit_status.py, so a later edit to CreditStatus cannot
# rewrite what this revision created.
CREDIT_STATUS = postgresql.ENUM("in_credit", "in_allowance", "overdrawn", name="credit_status", create_type=False)


def upgrade() -> None:
    # Before the table that uses it.
    CREDIT_STATUS.create(op.get_bind())

    op.create_table(
        "credit_status_transition",
        sa.Column("uuid", sa.Uuid(), nullable=False),
        sa.Column("workspace", sqlmodel.sql.sqltypes.AutoString(), nullable=False),
        sa.Column("status", CREDIT_STATUS, nullable=False),
        sa.Column("previous_status", CREDIT_STATUS, nullable=False),
        sa.Column("balance", sa.Numeric(), nullable=False),
        sa.Column("allowance", sa.Numeric(), nullable=True),
        sa.Column("recorded_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("published_at", sa.TIMESTAMP(timezone=True), nullable=True),
        sa.CheckConstraint("status <> previous_status", name=op.f("ck_credit_status_transition_is_a_change")),
        sa.CheckConstraint("allowance >= 0", name=op.f("ck_credit_status_transition_allowance_is_not_negative")),
        sa.PrimaryKeyConstraint("uuid", name=op.f("pk_credit_status_transition")),
    )
    op.create_index(
        "credit_status_transition_workspace_recorded_index",
        "credit_status_transition",
        ["workspace", "recorded_at"],
        unique=False,
    )

    op.drop_index("credit_ledger_workspace_recorded_index", table_name="credit_ledger_transaction")
    op.create_index(
        "credit_ledger_workspace_recorded_index",
        "credit_ledger_transaction",
        ["workspace", "recorded_at"],
        unique=False,
        postgresql_include=["credits"],
    )


def downgrade() -> None:
    op.drop_index("credit_ledger_workspace_recorded_index", table_name="credit_ledger_transaction")
    op.create_index(
        "credit_ledger_workspace_recorded_index",
        "credit_ledger_transaction",
        ["workspace", "recorded_at"],
        unique=False,
    )

    op.drop_index("credit_status_transition_workspace_recorded_index", table_name="credit_status_transition")
    op.drop_table("credit_status_transition")
    CREDIT_STATUS.drop(op.get_bind())
