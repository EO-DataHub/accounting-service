"""add the allowance history

T16 stage 2. `default_allowance_change` and `allowance_override_change` are append-only
histories: the allowance in force is the latest row of each (ADR 0001). Two tables rather than
one with a null workspace for the default, because the two differ: a default may not be
unlimited or removed, so it needs no `kind` and its allowance is never null.

Seeds the default allowance at 100, the figure agreed on eodhp-sparkgeo-pm#219, as an ordinary
history row with no actor. The models read the default from this table and nowhere else, so a
database without the row has no default and its allowance reads fail.

The enum is created and dropped by hand, for the reason given in 0b4b174175ad.

The downgrade is real: both tables are new on the way in. It discards any allowance a hub admin
set since.

Revision ID: 11734855caf5
Revises: 5e8a1c7d2b94
Create Date: 2026-12-08
"""

from collections.abc import Sequence

import sqlalchemy as sa

# SQLModel maps str to AutoString, which autogenerate writes into revisions without importing.
# The submodule is named explicitly because sqlmodel/__init__.py does not re-export `sql`.
import sqlmodel.sql.sqltypes
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "11734855caf5"
down_revision: str | None = "5e8a1c7d2b94"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

# Spelled out rather than imported from allowance.py, so a later edit to OverrideChangeKind
# cannot rewrite what this revision created.
OVERRIDE_CHANGE_KIND = postgresql.ENUM("set", "unlimited", "removed", name="override_change_kind", create_type=False)

SEEDED_DEFAULT = 100
SEED_REASON = "Seeded by migration: the default agreed on eodhp-sparkgeo-pm#219"


def upgrade() -> None:
    # Before the table that uses it.
    OVERRIDE_CHANGE_KIND.create(op.get_bind())

    op.create_table(
        "allowance_override_change",
        sa.Column("uuid", sa.Uuid(), nullable=False),
        sa.Column("workspace", sqlmodel.sql.sqltypes.AutoString(), nullable=False),
        sa.Column("kind", OVERRIDE_CHANGE_KIND, nullable=False),
        sa.Column("allowance", sa.Numeric(), nullable=True),
        sa.Column("reason", sqlmodel.sql.sqltypes.AutoString(), nullable=False),
        sa.Column("created_by", sa.Uuid(), nullable=True),
        sa.Column("recorded_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.CheckConstraint(
            "(kind = 'set') = (allowance IS NOT NULL)", name=op.f("ck_allowance_override_change_amount_matches_kind")
        ),
        sa.CheckConstraint("btrim(reason) <> ''", name=op.f("ck_allowance_override_change_reason_is_given")),
        sa.CheckConstraint("allowance >= 0", name=op.f("ck_allowance_override_change_allowance_is_not_negative")),
        sa.PrimaryKeyConstraint("uuid", name=op.f("pk_allowance_override_change")),
    )
    op.create_index(
        "allowance_override_change_workspace_recorded_index",
        "allowance_override_change",
        ["workspace", "recorded_at"],
        unique=False,
    )

    op.create_table(
        "default_allowance_change",
        sa.Column("uuid", sa.Uuid(), nullable=False),
        sa.Column("allowance", sa.Numeric(), nullable=False),
        sa.Column("reason", sqlmodel.sql.sqltypes.AutoString(), nullable=False),
        sa.Column("created_by", sa.Uuid(), nullable=True),
        sa.Column("recorded_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.CheckConstraint("btrim(reason) <> ''", name=op.f("ck_default_allowance_change_reason_is_given")),
        sa.CheckConstraint("allowance >= 0", name=op.f("ck_default_allowance_change_allowance_is_not_negative")),
        sa.PrimaryKeyConstraint("uuid", name=op.f("pk_default_allowance_change")),
    )
    op.create_index(
        op.f("ix_default_allowance_change_recorded_at"), "default_allowance_change", ["recorded_at"], unique=False
    )

    op.execute(
        sa.text(
            "INSERT INTO default_allowance_change (uuid, allowance, reason, created_by, recorded_at) "
            "VALUES (gen_random_uuid(), :allowance, :reason, NULL, clock_timestamp())"
        ).bindparams(allowance=SEEDED_DEFAULT, reason=SEED_REASON)
    )


def downgrade() -> None:
    op.drop_index(op.f("ix_default_allowance_change_recorded_at"), table_name="default_allowance_change")
    op.drop_table("default_allowance_change")
    op.drop_index("allowance_override_change_workspace_recorded_index", table_name="allowance_override_change")
    op.drop_table("allowance_override_change")
    OVERRIDE_CHANGE_KIND.drop(op.get_bind())
