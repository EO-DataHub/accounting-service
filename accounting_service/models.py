"""Wrap a column in `col()` before reaching for a suppression. SQLModel declares fields as plain
annotations, so `cls.sku == sku` types as a `bool` rather than as a SQL expression.
"""

import logging
import uuid
from collections.abc import Callable, Iterable, Iterator, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any, NamedTuple, Self
from uuid import UUID, uuid4

import eodhp_utils.pulsar.messages
from pydantic_core import PydanticUndefined
from sqlalchemy import (
    TIMESTAMP,
    CheckConstraint,
    ColumnElement,
    CompoundSelect,
    CursorResult,
    Index,
    MetaData,
    Select,
    String,
    Text,
    UniqueConstraint,
    Uuid,
    and_,
    cast,
    except_,
    false,
    func,
    literal_column,
    null,
    or_,
    select,
    text,
    union,
)
from sqlalchemy import Enum as SAEnum
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Mapped, Session, aliased, selectinload
from sqlalchemy.orm.strategy_options import _AbstractLoad
from sqlmodel import Field as SQLModelField
from sqlmodel import Relationship, SQLModel, col

from accounting_service.allowance import (
    AllowanceSource,
    EffectiveAllowance,
    OverrideChange,
    OverrideChangeKind,
    effective_allowance,
)
from accounting_service.configuration import ConfiguredItem
from accounting_service.consumption import ConsumptionWindow, RateSample, estimate_consumption
from accounting_service.credit_status import INITIAL_STATUS, CreditStatus, credit_status
from accounting_service.pricing import ConfiguredPolicy, PolicyFingerprint, PricedUsage, RateCard
from accounting_service.timestamps import as_naive_utc, as_utc, datetime_default_to_utc

# The naming convention is set on SQLModel's own MetaData so that indexes, unique constraints,
# check constraints, foreign keys and primary keys all get deterministic names. Alembic matches
# constraints by name, so a later revision cannot reference one that was named by PostgreSQL.
SQLModel.metadata = MetaData(
    naming_convention={
        "ix": "ix_%(column_0_label)s",
        "uq": "uq_%(table_name)s_%(column_0_name)s",
        "ck": "ck_%(table_name)s_%(constraint_name)s",
        "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
        "pk": "pk_%(table_name)s",
    }
)


metadata = SQLModel.metadata

# How many times to retry a version another replica claimed first.
_MINT_ATTEMPTS = 3


def aware_timestamp(
    *,
    default: object = PydanticUndefined,
    index: bool = False,
) -> Any:  # noqa: ANN401 - SQLModel's Field() returns Any so it can be assigned to any field
    """Declare a `timestamptz` column."""
    return SQLModelField(
        sa_type=TIMESTAMP(timezone=True),  # pyright: ignore[reportArgumentType]
        default=default,
        index=index,
    )


def pg_enum(values: "type[StrEnum]", name: str) -> Any:  # noqa: ANN401 - as aware_timestamp, SQLModel's Field() returns Any
    """Declare a native PostgreSQL enum column over a `StrEnum`."""
    return SQLModelField(
        sa_type=SAEnum(values, name=name, values_callable=lambda enum: [member.value for member in enum]),  # pyright: ignore[reportArgumentType]
    )


class WorkspaceAccount(SQLModel, table=True):
    """
    This records which account contains each workspace.

    This is not the authoritative data, which is held by the workspace service and sent via Pulsar.
    """

    __tablename__ = "workspace_account"  # pyright: ignore[reportAssignmentType]

    workspace: str = SQLModelField(index=True, primary_key=True)
    account: UUID = SQLModelField(index=True)

    @staticmethod
    def record_mapping(session: Session, account: UUID, workspace: str) -> bool:
        # We don't allow workspaces to move between accounts, so we only insert a record if
        # there isn't one already.
        result = session.execute(
            text(
                "INSERT INTO workspace_account (workspace, account) "
                + "SELECT cast(:workspace as text), :account "
                + "WHERE NOT EXISTS ("
                + "SELECT 1 FROM workspace_account "
                + "WHERE workspace=:workspace)"
            ),
            [
                {
                    "workspace": workspace,
                    "account": account,
                }
            ],
        )

        assert isinstance(result, CursorResult)  # Makes mypy happy
        return result.rowcount > 0

    @classmethod
    def known_workspaces(cls, session: Session, *, unmapped: bool = False, ungranted: bool = False) -> list[str]:
        """Every workspace this service has heard of, sorted.

        A workspace becomes known by sending usage, by having its `workspace-settings` message
        recorded, or by an admin granting it credits or assigning it a category, and any of
        these can happen without the others. This table holds only the second, so on its own it
        is not the list. A workspace granted credits before it has used anything is the case
        the last two cover.

        With `unmapped`, only the workspaces that have sent usage but have no account here, and
        whose usage therefore cannot be tied to an account.

        With `ungranted`, leave out every workspace that has ever had a grant. This service has
        no creation date for a workspace, so "never granted" is how a new one is found. A
        reversed grant still counts, so a deliberate clawback is not undone by granting again.
        """
        return sorted(session.execute(cls.known_workspaces_query(unmapped=unmapped, ungranted=ungranted)).scalars())

    @classmethod
    def known_workspaces_query(cls, *, unmapped: bool = False, ungranted: bool = False) -> CompoundSelect:
        """`known_workspaces` as a statement, one `workspace` column, for a query to build on."""
        usage = [
            _distinct_workspaces(col(BillingEvent.workspace)),
            _distinct_workspaces(col(BillableResourceConsumptionRateSample.workspace)),
        ]
        mapped = select(col(cls.workspace))

        if unmapped:
            known = except_(union(*usage), mapped)
        else:
            known = union(
                *usage,
                mapped,
                select(col(CreditLedgerTransaction.workspace)),
                select(col(WorkspaceCategory.workspace)),
            )

        if ungranted:
            granted = select(col(CreditLedgerTransaction.workspace)).where(
                col(CreditLedgerTransaction.transaction_type) == TransactionType.GRANT
            )
            known = except_(known.subquery().select(), granted)

        return known


def _distinct_workspaces(column: Mapped[str]) -> Select[tuple[str]]:
    """The distinct values of a usage table's `workspace` column, one index probe per value.

    A loose index scan: a recursive CTE that starts at the smallest workspace and steps to the
    next with `workspace > previous ORDER BY workspace LIMIT 1`, each step answered from the
    table's `(workspace, ...)` index. PostgreSQL has no skip scan, so a plain `DISTINCT` or
    `UNION` here would read every row of the table, and the usage tables hold millions.
    """
    first = select(column.label("workspace")).order_by(column).limit(1)
    steps = first.cte(recursive=True)
    following = select(column).where(column > steps.c.workspace).order_by(column).limit(1).scalar_subquery()
    steps = steps.union_all(select(following).where(steps.c.workspace.is_not(None)))
    return select(steps.c.workspace).where(steps.c.workspace.is_not(None))


class WorkspaceCategory(SQLModel, table=True):
    """Which pricing category a workspace is charged under."""

    __tablename__ = "workspace_category"  # pyright: ignore[reportAssignmentType]

    workspace: str = SQLModelField(primary_key=True)
    category: str
    updated_at: datetime = aware_timestamp(default=func.now())
    updated_by: UUID | None = SQLModelField(default=None)

    @classmethod
    def category_for(cls, session: Session, workspace: str) -> str | None:
        """The category assigned to this workspace, or None if it has none."""
        return session.execute(select(col(cls.category)).where(col(cls.workspace) == workspace)).scalar_one_or_none()

    @classmethod
    def assign(cls, session: Session, workspace: str, category: str, updated_by: UUID | None = None) -> None:
        """Set this workspace's category, replacing any existing assignment."""
        session.execute(
            insert(cls)
            .values(workspace=workspace, category=category, updated_at=func.now(), updated_by=updated_by)
            .on_conflict_do_update(
                index_elements=["workspace"],
                set_={"category": category, "updated_at": func.now(), "updated_by": updated_by},
            )
        )


class DefaultAllowanceChange(SQLModel, table=True):
    """One change to the default allowance: the allowance of every workspace with no override.

    Append-only, so the default in force is the latest row and the earlier ones are its history
    (A10). The migration that created this table seeds the first row, with no actor. The default
    may not be unlimited (A12), so the allowance is never null here.
    """

    __tablename__ = "default_allowance_change"  # pyright: ignore[reportAssignmentType]

    uuid: UUID = SQLModelField(default_factory=uuid4, primary_key=True)
    allowance: Decimal
    reason: str
    # The hub_admin responsible. Null for the seed the migration wrote.
    created_by: UUID | None = SQLModelField(default=None)
    # clock_timestamp() rather than now(), which is the same for every row a transaction writes:
    # two changes in one transaction would tie, and the latest change would be arbitrary.
    recorded_at: datetime = aware_timestamp(default=func.clock_timestamp(), index=True)

    __table_args__ = (
        CheckConstraint("allowance >= 0", name="allowance_is_not_negative"),
        CheckConstraint("btrim(reason) <> ''", name="reason_is_given"),
    )

    @property
    def recorded_at_utc(self) -> datetime:
        return as_utc(self.recorded_at)

    @classmethod
    def current(cls, session: Session) -> Decimal:
        """The default allowance in force.

        Raises if there is none, which means the database was not migrated: the migration seeds
        one, and nothing deletes from this table.
        """
        allowance = session.execute(
            select(col(cls.allowance)).order_by(col(cls.recorded_at).desc()).limit(1)
        ).scalar_one_or_none()
        if allowance is None:
            raise LookupError("No default allowance is recorded. Has the database been migrated?")

        return allowance

    @classmethod
    def history(cls, session: Session) -> Sequence[Self]:
        """Every change to the default, newest first."""
        return session.execute(select(cls).order_by(col(cls.recorded_at).desc())).scalars().all()

    @classmethod
    def record(cls, session: Session, allowance: Decimal, reason: str, created_by: UUID | None) -> Self:
        """Record a new default. Does not settle or commit.

        The caller settles every workspace that follows the default
        (`AllowanceOverrideChange.workspaces_following_default`) before it commits (ADR 0003).
        """
        change = cls(allowance=allowance, reason=reason, created_by=created_by)
        session.add(change)
        session.flush()

        return change


class AllowanceOverrideChange(SQLModel, table=True):
    """One change to a workspace's allowance override: set to an amount, set to unlimited, or
    removed.

    Append-only, so a removal is a row of its own and the override it removed stays on record
    (ADR 0001). The workspace's override in force is its latest row, unless that is a removal.
    """

    __tablename__ = "allowance_override_change"  # pyright: ignore[reportAssignmentType]

    uuid: UUID = SQLModelField(default_factory=uuid4, primary_key=True)
    workspace: str
    kind: OverrideChangeKind = pg_enum(OverrideChangeKind, "override_change_kind")
    # The amount for `set`. Null for `unlimited` and `removed`, which `kind` tells apart.
    allowance: Decimal | None = SQLModelField(default=None)
    reason: str
    # The hub_admin responsible.
    created_by: UUID | None = SQLModelField(default=None)
    # clock_timestamp(), as on DefaultAllowanceChange.
    recorded_at: datetime = aware_timestamp(default=func.clock_timestamp())

    __table_args__ = (
        Index("allowance_override_change_workspace_recorded_index", "workspace", "recorded_at"),
        CheckConstraint("allowance >= 0", name="allowance_is_not_negative"),
        CheckConstraint("(kind = 'set') = (allowance IS NOT NULL)", name="amount_matches_kind"),
        CheckConstraint("btrim(reason) <> ''", name="reason_is_given"),
    )

    @property
    def recorded_at_utc(self) -> datetime:
        return as_utc(self.recorded_at)

    def as_override_change(self) -> OverrideChange:
        return OverrideChange(kind=self.kind, allowance=self.allowance)

    @classmethod
    def history(cls, session: Session, workspace: str) -> Sequence[Self]:
        """Every change to this workspace's override, newest first."""
        return (
            session.execute(select(cls).where(col(cls.workspace) == workspace).order_by(col(cls.recorded_at).desc()))
            .scalars()
            .all()
        )

    @classmethod
    def latest(cls, session: Session, workspace: str) -> Self | None:
        """This workspace's latest override change, or None if it has never had one."""
        return session.execute(
            select(cls).where(col(cls.workspace) == workspace).order_by(col(cls.recorded_at).desc()).limit(1)
        ).scalar_one_or_none()

    @classmethod
    def effective(cls, session: Session, workspace: str) -> EffectiveAllowance:
        """The allowance in force for this workspace, and where it comes from."""
        latest = cls.latest(session, workspace)

        return effective_allowance(
            DefaultAllowanceChange.current(session),
            latest.as_override_change() if latest is not None else None,
        )

    @classmethod
    def record(
        cls,
        session: Session,
        workspace: str,
        change: OverrideChange,
        reason: str,
        created_by: UUID | None,
    ) -> Self:
        """Record a change to the workspace's override. Does not settle or commit (ADR 0003).

        Removing an override when none is in force raises NoOverrideError and records nothing
        (A14). The workspace lock is taken before that check, so two concurrent removals cannot
        both pass it.
        """
        lock_workspace(session, workspace)

        if change.kind == OverrideChangeKind.REMOVED:
            latest = cls.latest(session, workspace)
            if latest is None or latest.kind == OverrideChangeKind.REMOVED:
                raise NoOverrideError(f"{workspace} has no allowance override to remove")

        row = cls(
            workspace=workspace,
            kind=change.kind,
            allowance=change.allowance,
            reason=reason,
            created_by=created_by,
        )
        session.add(row)
        session.flush()

        return row

    @classmethod
    def workspaces_following_default(cls, session: Session) -> list[str]:
        """Every known workspace (`WorkspaceAccount.known_workspaces`) with no override in
        force, sorted. These are the workspaces a change to the default reaches (S7)."""
        latest = (
            select(col(cls.workspace), col(cls.kind))
            .distinct(col(cls.workspace))
            .order_by(col(cls.workspace), col(cls.recorded_at).desc())
            .subquery()
        )
        overridden = select(latest.c.workspace).where(latest.c.kind != OverrideChangeKind.REMOVED)
        known = WorkspaceAccount.known_workspaces_query().subquery()

        return sorted(session.execute(select(known.c.workspace).where(known.c.workspace.not_in(overridden))).scalars())


class NoOverrideError(LookupError):
    """A removal of a workspace's override when none is in force (A14)."""


class BillingItemBase(SQLModel):
    """
    The fields a BillingItem has, shared by the table and the API response.

    A BillingItem is a thing we sell: a unit of CPU time, a unit of bandwidth, etc.
    """

    uuid: UUID = SQLModelField(default_factory=uuid4, primary_key=True)  # Internal ID

    sku: str = SQLModelField(
        index=True,
        description="Human-readable codename (SKU/stock-keeping unit) for the item",
        schema_extra={"examples": ["wfcpu"]},
    )
    name: str = SQLModelField(
        description="Human-readable name for the item",
        schema_extra={"examples": ["Workflow CPU seconds"]},
    )
    unit: str = SQLModelField(
        description="Unit the item is priced in",
        schema_extra={"examples": ["GB-months"]},
    )


class BillingItem(BillingItemBase, table=True):
    __tablename__ = "billing_item"  # pyright: ignore[reportAssignmentType]

    @classmethod
    def find_billing_items(cls, session: Session) -> Iterator[Self]:
        """Returns all user-visible BillingItems in order of SKU."""
        query = select(cls).order_by(cls.sku)
        return map(lambda r: r[0], session.execute(query))

    @classmethod
    def find_billing_item(cls, session: Session, sku: str) -> Self | None:
        """Returns a specified BillingItem, assuming it's visible."""
        query = select(cls).where(col(cls.sku) == sku)
        result = session.execute(query).first()
        return result[0] if result else None

    @classmethod
    def ensure_sku_exists(cls, session: Session, sku: str) -> Self | None:
        """This creates a stub BillingItem for an SKU if none already exists."""
        rnd_uuid = uuid.uuid4()
        session.execute(
            text(
                "INSERT INTO billing_item (uuid, sku, name, unit) "
                + "SELECT :uuid, cast(:sku as text), '', '' "
                + "WHERE NOT EXISTS ("
                + "    SELECT 1 FROM billing_item "
                + "    WHERE sku=:sku)"
            ),
            [
                {
                    "sku": sku,
                    "uuid": rnd_uuid,
                }
            ],
        )

    @classmethod
    def upsert_configured_item(cls, session: Session, entry: ConfiguredItem) -> None:
        """Insert or update a BillingItem from a validated configuration entry.

        The item is inserted when its SKU is unknown, otherwise its name and unit are updated.
        """
        item_obj = cls.find_billing_item(session, entry.sku)

        if item_obj:
            item_obj.name = entry.name
            item_obj.unit = entry.unit
        else:
            session.add(BillingItem(sku=entry.sku, name=entry.name, unit=entry.unit))


def _next_version(session: Session) -> int:
    """One past the highest version stored."""
    return (session.execute(select(func.max(col(PricingPolicy.version)))).scalar() or 0) + 1


class PricingPolicy(SQLModel, table=True):
    """Rows are immutable once written. A correction adds a new policy pointing at the one it
    corrects through `corrects_id`, which is what lets an already-charged period be re-priced
    without destroying the record of what was charged at the time.

    Bi-temporal. `valid_from` and `valid_until` say which usage the policy applies to;
    `configured_at` says when the decision was taken. Resolution orders by `configured_at`
    descending, so a correcting policy wins over the policy it corrects.
    """

    __tablename__ = "pricing_policy"  # pyright: ignore[reportAssignmentType]

    uuid: UUID = SQLModelField(default_factory=uuid4, primary_key=True)

    version: int = SQLModelField(unique=True)

    valid_from: datetime = aware_timestamp()
    valid_until: datetime | None = aware_timestamp(default=None)
    configured_at: datetime = aware_timestamp(default=func.now())

    # Set when this policy corrects an earlier one.
    corrects_id: UUID | None = SQLModelField(default=None, foreign_key="pricing_policy.uuid")

    # Applied to a workspace that has no category assignment yet.
    default_category: str

    # Why this calibration happened. Feeds the audit log.
    reason: str | None = None

    rates: list["PricingPolicyRate"] = Relationship(back_populates="policy")
    category_multipliers: list["PricingPolicyCategoryMultiplier"] = Relationship(back_populates="policy")

    __table_args__ = (
        CheckConstraint(
            "valid_until IS NULL OR valid_from <= valid_until",
            name="validity_order",
        ),
    )

    @classmethod
    def current(cls, session: Session) -> Self | None:
        """The policy in force, or None when none has been loaded yet."""
        return (
            session.execute(
                select(cls)
                .options(*_policy_load_options())
                .order_by(col(cls.configured_at).desc(), col(cls.version).desc())
                .limit(1)
            )
            .scalars()
            .first()
        )

    @classmethod
    def resolve(cls, session: Session, at: datetime) -> Self | None:
        """The policy that prices usage occurring at `at`, or None when none is stored.

        The most recently configured policy whose `valid_from` is at or before `at`, ties
        breaking on `version` descending.

        When `at` predates every policy, the earliest policy prices it.

        Distinct from `current()`, which ignores validity and answers "what did we configure
        last" for the loader. A policy dated next month is the last configured and prices
        nothing today.
        """
        applicable = (
            select(cls)
            .options(*_policy_load_options())
            .where(col(cls.valid_from) <= at)
            .order_by(col(cls.configured_at).desc(), col(cls.version).desc())
            .limit(1)
        )

        if policy := session.execute(applicable).scalars().first():
            return policy

        earliest = (
            select(cls).options(*_policy_load_options()).order_by(col(cls.valid_from), col(cls.version)).limit(1)
        )

        return session.execute(earliest).scalars().first()

    def fingerprint(self) -> PolicyFingerprint:
        """What this policy would have to match for a document to leave it alone."""
        return PolicyFingerprint.of(
            valid_from=self.valid_from,
            default_category=self.default_category,
            rates=[(rate.item.sku, rate.credits_per_unit) for rate in self.rates],
            category_multipliers=[(entry.category, entry.multiplier) for entry in self.category_multipliers],
        )

    def rate_card(self) -> RateCard:
        """This policy's numbers, in the form pricing needs them."""
        return RateCard.of(
            default_category=self.default_category,
            rates=[(rate.item.sku, rate.credits_per_unit) for rate in self.rates],
            category_multipliers=[(entry.category, entry.multiplier) for entry in self.category_multipliers],
        )

    @classmethod
    def load_configured_policy(cls, session: Session, entry: ConfiguredPolicy) -> Self | None:
        """Mint a new version, or return None when the document is already in force.

        Called on every ingester pod start, so the common case is an unchanged document and
        this does nothing. Only a change to the numbers, the default category or `valid_from`
        mints a version - see PolicyFingerprint.

        Two replicas starting together both see the same current policy and both try to mint
        the same version. The unique constraint refuses the second, and this recovers rather
        than failing the pod: the write happens inside a savepoint so the caller's transaction
        survives, and the loser re-reads.

        Raises ValueError for a rate naming a SKU that does not exist. Items load before the
        policy, so a document may introduce an item and rate it in the same pass.
        """
        wanted = entry.fingerprint

        current = cls.current(session)
        if current is not None and current.fingerprint() == wanted:
            logging.debug("Pricing policy version %s is already in force", current.version)
            return None

        items = cls._resolve_rated_items(session, entry)

        for remaining in reversed(range(_MINT_ATTEMPTS)):
            version = _next_version(session)

            try:
                with session.begin_nested():
                    policy = cls(
                        version=version,
                        valid_from=entry.valid_from,
                        default_category=entry.default_category,
                        reason=entry.reason,
                    )
                    # The generated __init__ knows nothing about relationships, so it reports
                    # policy_id as missing even though SQLAlchemy fills it in on flush.
                    policy.rates = [
                        PricingPolicyRate(  # pyright: ignore[reportCallIssue]
                            item_id=items[rate.sku], credits_per_unit=rate.credits_per_unit
                        )
                        for rate in entry.rates
                    ]
                    policy.category_multipliers = [
                        PricingPolicyCategoryMultiplier(  # pyright: ignore[reportCallIssue]
                            category=item.category, multiplier=item.multiplier
                        )
                        for item in entry.category_multipliers
                    ]
                    session.add(policy)
                    session.flush()
            except IntegrityError:
                logging.info("Pricing policy version %s was taken while loading; re-reading", version)
                session.expire_all()

                current = cls.current(session)
                if current is not None and current.fingerprint() == wanted:
                    return None

                if not remaining:
                    raise

                continue

            logging.info("Minted pricing policy version %s", version)

            return policy

        # Unreachable: the last attempt either returns or re-raises.
        raise AssertionError

    @classmethod
    def _resolve_rated_items(cls, session: Session, entry: ConfiguredPolicy) -> dict[str, UUID]:
        skus = [rate.sku for rate in entry.rates]

        found = {
            sku: uuid
            for sku, uuid in session.execute(
                select(col(BillingItem.sku), col(BillingItem.uuid)).where(col(BillingItem.sku).in_(skus))
            ).all()
        }

        if missing := sorted(set(skus) - set(found)):
            raise ValueError(f"`pricing_policy.rates` names SKUs which do not exist: {', '.join(missing)}")

        return found


class PricingPolicyRate(SQLModel, table=True):
    """The credits charged per unit of one SKU under one policy."""

    __tablename__ = "pricing_policy_rate"  # pyright: ignore[reportAssignmentType]

    uuid: UUID = SQLModelField(default_factory=uuid4, primary_key=True)
    policy_id: UUID = SQLModelField(foreign_key="pricing_policy.uuid")
    item_id: UUID = SQLModelField(foreign_key="billing_item.uuid")
    credits_per_unit: Decimal

    policy: PricingPolicy = Relationship(back_populates="rates")
    item: BillingItem = Relationship()

    __table_args__ = (UniqueConstraint("policy_id", "item_id"),)


class PricingPolicyCategoryMultiplier(SQLModel, table=True):
    """The multiplier applied to every rate in one policy, for one workspace category.

    An unknown category resolves to `default_category`, so a value nobody has configured is a pricing
    decision rather than a validation failure.
    """

    __tablename__ = "pricing_policy_category_multiplier"  # pyright: ignore[reportAssignmentType]

    uuid: UUID = SQLModelField(default_factory=uuid4, primary_key=True)
    policy_id: UUID = SQLModelField(foreign_key="pricing_policy.uuid")
    category: str
    multiplier: Decimal

    policy: PricingPolicy = Relationship(back_populates="category_multipliers")

    __table_args__ = (UniqueConstraint("policy_id", "category"),)


def _policy_load_options() -> tuple[_AbstractLoad, ...]:
    """Eager-load a policy's rates, their items, and its category multipliers."""
    return (
        selectinload(PricingPolicy.rates).selectinload(  # pyright: ignore[reportArgumentType]
            PricingPolicyRate.item  # pyright: ignore[reportArgumentType]
        ),
        selectinload(PricingPolicy.category_multipliers),  # pyright: ignore[reportArgumentType]
    )


class TimeAggregation(StrEnum):
    """Periods that usage data can be totalled over."""

    DAY = "day"
    WEEK = "week"
    MONTH = "month"
    QUARTER = "quarter"

    @property
    def interval(self) -> str:
        """The length of one period, as PostgreSQL interval input.

        Each period is a calendar one in UTC, starting where `date_trunc` puts it: a week at
        Monday 00:00, a quarter on 1 January, April, July or October. PostgreSQL has no
        quarter unit for intervals, which is why this is spelled out rather than derived from
        the value.
        """
        match self:
            case TimeAggregation.DAY:
                return "1 day"
            case TimeAggregation.WEEK:
                return "1 week"
            case TimeAggregation.MONTH:
                return "1 month"
            case TimeAggregation.QUARTER:
                return "3 months"


def _aggregate_index(period: TimeAggregation) -> Index:
    """The index that lets `find_billing_events` total over `period` in index order.

    Its expressions must be the ones that query groups by, so both are built from the same
    `TimeAggregation` rather than written out twice.
    """
    period_start = f"date_trunc('{period.value}', event_start AT TIME ZONE 'UTC')"

    return Index(
        f"billingevent_{period.value}_aggregate_index",
        text(period_start),
        text(f"({period_start} + '{period.interval}'::interval)"),
        "workspace",
        "item_id",
    )


class UsageDimension(StrEnum):
    """Dimensions that aggregated usage can be broken down by, beside the period itself.

    A dimension that is not grouped is reported as NULL rather than as one of the values it
    spans, because an aggregated row covers all of them. Period is not a member: it is
    carried by `TimeAggregation`, which decides whether there is any aggregation at all.
    """

    USER = "user"
    SKU = "sku"
    WORKSPACE = "workspace"


# The order dimensions are written into a GROUP BY, so that one request always compiles to
# one statement whatever order the caller's set iterates in.
USAGE_DIMENSION_ORDER = (UsageDimension.SKU, UsageDimension.USER, UsageDimension.WORKSPACE)

# What the usage reads grouped by before grouping was selectable. It stays the default so
# that a caller who does not ask keeps the shape it already had.
DEFAULT_USAGE_DIMENSIONS = frozenset({UsageDimension.SKU, UsageDimension.WORKSPACE})


class _OrderKeyColumn(NamedTuple):
    """One column of an ordering key: the column, how to read a row's value for it, and whether
    that value can be NULL.

    A nullable column is compared with NULL-aware operators, which PostgreSQL will not answer
    from an index, so only mark one that no index leads with.
    """

    column: Mapped[Any]
    read: Callable[[Any], Any]
    nullable: bool = False


def _strictly_after(key: Sequence[_OrderKeyColumn], row: "BillingEvent") -> ColumnElement[bool]:
    """Everything sorting after `row`, over an ordering key of columns and how to read them.

    Spelled out as equality on each prefix rather than as a row-value comparison, because
    PostgreSQL will not use an index for `(a, b) > (:a, :b)` here.

    ORDER BY puts NULLs last, so on a nullable column "after" is a greater value or a NULL, and
    nothing at all sorts after a NULL.
    """

    def same(element: _OrderKeyColumn) -> ColumnElement[bool]:
        value = element.read(row)

        return element.column.is_not_distinct_from(value) if element.nullable else element.column == value

    def after(element: _OrderKeyColumn) -> ColumnElement[bool]:
        value = element.read(row)

        if not element.nullable:
            return element.column > value

        return or_(element.column > value, element.column.is_(None)) if value is not None else false()

    return or_(
        *(and_(*(same(earlier) for earlier in key[:position]), after(element)) for position, element in enumerate(key))
    )


class PagingCursorNotFound(Exception):
    """Raised when paging from a row that does not exist.

    One base so the API maps every such case to a 404 through a single handler, rather than
    growing a handler per read.
    """


class AfterBillingEventNotFound(PagingCursorNotFound):
    """Raised when paging and specifying the page after an unknown event"""

    pass


class AfterTransactionNotFound(PagingCursorNotFound):
    """Raised when paging and specifying the page after an unknown ledger transaction"""

    pass


class UsageRow(NamedTuple):
    """One row of usage: what was consumed, and what it cost.

    `credits` is positive - the credits this usage consumed - so it reads alongside
    `quantity` rather than against it. The ledger stores a debit negative, and this is the
    negation of the sum over every ledger row referencing the event, so a reversal nets
    against the charge it corrects (D12) and a fully reversed charge reports zero.

    Zero also means "not charged": usage recorded before any policy priced it keeps its
    quantity and reports no credits (`ingester/messager.py` logs each such event at error).
    The two cases are indistinguishable here by design - this endpoint reports what the
    ledger holds, and the audit surface is where an uncharged event is a finding.
    """

    event: "BillingEvent"
    credits: Decimal


class BillingEvent(SQLModel, table=True):
    """This records a particular workspace's consumption of a particular BillingItem at a particular
    time or over a particular period. This consumption is priced at its start date.

    BillingEvents can be aggregated over time. A series of billing events can be combined if
    the user, workspace and item are the same and if they occur within the same day. The UUID
    of the first event is kept. They can also be split if the event time period includes
    midnight.

    The 'workspace' field should always refer to a workspace in WorkspaceAccount, but there is
    no foreign key: messages from the workspace service may arrive late or never, and losing a
    billing event is worse than holding a dangling reference.
    """

    __tablename__ = "billing_event"  # pyright: ignore[reportAssignmentType]

    uuid: UUID = SQLModelField(default_factory=uuid4, primary_key=True)
    event_start: datetime = aware_timestamp()
    event_end: datetime = aware_timestamp()
    item_id: UUID = SQLModelField(foreign_key="billing_item.uuid")
    user: UUID | None = SQLModelField(default=None)  # None for, for example, workspace storage.
    workspace: str
    quantity: float  # The units involved are defined in the BillingItem

    item: BillingItem = Relationship()

    @property
    def event_start_utc(self) -> datetime:
        return as_utc(self.event_start)

    @property
    def event_end_utc(self) -> datetime:
        return as_utc(self.event_end)

    __table_args__ = (
        Index(
            "billingevent_workspace_eventstart_index",
            "workspace",
            "event_start",
        ),
        CheckConstraint("event_start <= event_end", name="start_before_end"),
        # One per TimeAggregation. These are listed in UNCOMPARED_INDEXES in alembic/env.py,
        # because PostgreSQL normalises the expressions and Alembic then reports them as
        # changed forever. That exclusion also stops autogenerate emitting them, so they are
        # written by hand in the migrations: add a period, or change one here, and you must
        # write the revision too, because `alembic check` reports clean when they are missing.
        *(_aggregate_index(period) for period in TimeAggregation),
    )

    @classmethod
    def find_billing_events(
        cls,
        session: Session,
        workspace: str | None = None,
        account: UUID | None = None,
        start: datetime | None = None,
        end: datetime | None = None,
        after: UUID | None = None,
        limit: int = 5_000,
        time_aggregation: TimeAggregation | None = None,
        user: UUID | None = None,
        sku: str | None = None,
        group_by: frozenset[UsageDimension] | None = None,
    ) -> Iterator[UsageRow]:
        """
        Find and return BillingEvents matching some criteria, each with what it cost.

        For paging, `after` should be the UUID of the last billing event on the previous page.

        time_aggregation gives totals per period for each combination of the grouping
        dimensions. Anything outside TimeAggregation raises ValueError rather than being
        ignored.

        group_by names those dimensions and defaults to DEFAULT_USAGE_DIMENSIONS. A dimension
        left out is not returned as well as not grouped: it comes back NULL, because one
        aggregated row spans several values of it and reporting any single one would be a
        lie. Grouping only means something over totals, so group_by without time_aggregation
        raises ValueError. The empty set totals over the period alone.

        `workspace`, `account`, `user` and `sku` select which events are counted, and apply
        before aggregation - they have to, because the column a filter tests may be NULL
        afterwards. `start` and `end` apply after it, and return every row overlapping
        `[start, end)`: an event if any of its duration falls in the range, and a period whole
        if any of it does. So a range from mid-February to mid-May returns all of January to
        June by quarter, and all of February to May by month. `end` is exclusive, so an `end`
        on a period boundary does not bring in the period it starts.

        Credits come from the ledger through a per-event sub-SELECT rather than from a direct
        join. One event carries one debit and may carry several corrections, so joining the
        ledger rows in would fan out and multiply `SUM(quantity)` by the number of rows. See
        `UsageRow` for what the figure means.
        """
        if group_by is not None and time_aggregation is None:
            raise ValueError("group_by describes how totals are grouped, so it needs time_aggregation")

        dimensions = DEFAULT_USAGE_DIMENSIONS if group_by is None else frozenset(group_by)

        # What one event cost: every ledger row referencing it, summed, one row per event.
        charged = (
            select(
                col(CreditLedgerTransaction.billing_event_id).label("billing_event_id"),
                func.sum(col(CreditLedgerTransaction.credits)).label("credits"),
            )
            .where(col(CreditLedgerTransaction.billing_event_id).is_not(None))
            .group_by(col(CreditLedgerTransaction.billing_event_id))
            .subquery()
        )

        # Row-level selection, written once against the table itself. Both branches below can
        # use it unchanged: the aggregated one puts it inside the sub-SELECT, and the raw one
        # has the table as its source anyway. `account` and `sku` are IN rather than joins so
        # that neither branch has to carry a join that exists only to filter.
        row_filters: list[Any] = []

        if workspace is not None:
            row_filters.append(col(cls.workspace) == workspace)

        if account is not None:
            row_filters.append(
                col(cls.workspace).in_(
                    select(col(WorkspaceAccount.workspace)).where(col(WorkspaceAccount.account) == account)
                )
            )

        if user is not None:
            row_filters.append(col(cls.user) == user)

        if sku is not None:
            row_filters.append(col(cls.item_id).in_(select(col(BillingItem.uuid)).where(col(BillingItem.sku) == sku)))

        # With no aggregation the raw table is the source of rows to filter, sort, page and
        # return. With aggregation it is a sub-SELECT computing the totals, and the UUID
        # assigned is the lexicographically largest of the rows aggregated. An event arriving
        # while a caller pages can therefore change a total's UUID, and `after` then names a
        # row that no longer exists and raises. The order itself does not depend on it: see
        # the ordering key below.
        if time_aggregation is not None:
            # Coerced rather than trusted: the value reaches SQL as a literal below, so the
            # closed set has to be enforced at runtime and not only in the type hints.
            period = TimeAggregation(time_aggregation)

            # PostgreSQL's timezone(zone, timestamptz) is what `AT TIME ZONE` compiles to, so
            # the aggregate indexes from `_aggregate_index` still match these expressions and
            # the GROUP BY still reads in index order with no sort.
            #
            # `pg_indexes` prints the two spellings differently, which makes it look as though
            # they diverge. They do not: the planner ignores that difference, and EXPLAIN gives
            # the same GroupAggregate at the same cost either way. Compare plans, not text.
            period_start = func.date_trunc(period.value, func.timezone("UTC", col(cls.event_start)))
            period_end = period_start + literal_column(f"'{period.interval}'::interval")

            # A dimension that is grouped reports its own column; one that is not reports NULL,
            # cast so that the subquery's type matches the table column it stands in for.
            projections: dict[UsageDimension, Any] = {
                UsageDimension.SKU: col(cls.item_id) if UsageDimension.SKU in dimensions else cast(null(), Uuid),
                UsageDimension.USER: col(cls.user) if UsageDimension.USER in dimensions else cast(null(), Uuid),
                UsageDimension.WORKSPACE: (
                    col(cls.workspace) if UsageDimension.WORKSPACE in dimensions else cast(null(), String)
                ),
            }

            # The outer join is to one row per event, not to the ledger itself: an event carries
            # one debit and may carry corrections, and joining those in directly would repeat
            # each event's quantity once per ledger row.
            aggregate = (
                select(
                    cast(func.max(cast(col(cls.uuid), Text)), Uuid).label("uuid"),
                    period_start.label("event_start"),
                    period_end.label("event_end"),
                    projections[UsageDimension.SKU].label("item_id"),
                    projections[UsageDimension.USER].label("user"),
                    projections[UsageDimension.WORKSPACE].label("workspace"),
                    func.sum(col(cls.quantity)).label("quantity"),
                    (-func.coalesce(func.sum(charged.c.credits), 0)).label("credits"),
                )
                .outerjoin(charged, charged.c.billing_event_id == col(cls.uuid))
                # USAGE_DIMENSION_ORDER rather than `dimensions`, so that the GROUP BY a given
                # request produces does not vary with set iteration order.
                .group_by(
                    period_start,
                    period_end,
                    *(projections[dimension] for dimension in USAGE_DIMENSION_ORDER if dimension in dimensions),
                )
                .where(*row_filters)
            )

            aggregated = aggregate.subquery()
            # adapt_on_names because the period columns are computed, not selected: a
            # `date_trunc(...) AS event_start` does not proxy `billing_event.event_start`, so
            # the default identity match leaves it pointing at the base table and the query
            # loses its FROM. Matching on the labels above is what makes the alias line up.
            billingevent_src = aliased(BillingEvent, aggregated, adapt_on_names=True)
            credits_col = aggregated.c.credits

            # The period columns are UTC wall-clock time with no zone, so the bounds are made
            # the same; see as_naive_utc. The first period included is the one `start` falls
            # in, which is where `period_first` begins.
            lower = None if start is None else as_naive_utc(start)
            upper = None if end is None else as_naive_utc(end)
            period_first = None if lower is None else func.date_trunc(period.value, lower)
        else:
            billingevent_src = cls
            # Negated and defaulted here rather than in the sub-SELECT, which stays as the
            # ledger stores it. NULL is an event with no ledger row at all.
            credits_col = -func.coalesce(charged.c.credits, 0)

            lower, upper, period_first = start, end, None

        # Column handles for everything below, named once so the paging comparison reads as the
        # tuple comparison it is.
        event_start_col = col(billingevent_src.event_start)
        event_end_col = col(billingevent_src.event_end)
        event_workspace = col(billingevent_src.workspace)
        event_user = col(billingevent_src.user)
        event_uuid = col(billingevent_src.uuid)
        item_sku = col(BillingItem.sku)

        # A complete and certain order, so that `after` names exactly one place in it. A
        # dimension that was not grouped is NULL on every row, which orders nothing and cannot
        # be compared against, so it is left out of the key entirely.
        #
        # Every dimension that was grouped is in it, which makes the columns before the UUID
        # the GROUP BY itself and so unique per row. The UUID has to be last and has to be
        # there - `after` names a row by it - but it is a MAX over the rows folded into a
        # total, so it grows as events arrive. A group whose place depended on it would move
        # under a caller paging through, and be returned on two consecutive pages.
        grouped_workspace = time_aggregation is None or UsageDimension.WORKSPACE in dimensions
        grouped_sku = time_aggregation is None or UsageDimension.SKU in dimensions
        # Aggregated only: a raw row is placed exactly by its own UUID already, and user is the
        # one key column that can be NULL, which costs the paging comparison its index.
        grouped_user = time_aggregation is not None and UsageDimension.USER in dimensions

        order_key: list[_OrderKeyColumn] = [
            _OrderKeyColumn(event_start_col, lambda row: row.event_start),
            _OrderKeyColumn(event_end_col, lambda row: row.event_end),
        ]

        if grouped_workspace:
            order_key.append(_OrderKeyColumn(event_workspace, lambda row: row.workspace))

        if grouped_sku:
            order_key.append(_OrderKeyColumn(item_sku, lambda row: row.item.sku))

        if grouped_user:
            order_key.append(_OrderKeyColumn(event_user, lambda row: row.user, nullable=True))

        order_key.append(_OrderKeyColumn(event_uuid, lambda row: row.uuid))

        all_billing_events = select(billingevent_src, credits_col.label("credits")).options(
            selectinload(billingevent_src.item)  # pyright: ignore[reportArgumentType]
        )

        # The join exists for the ordering and paging predicates, which compare BillingItem.sku.
        # It does not populate `item`, so reading event.item.sku on the way out cost one query
        # per row; selectinload above rather than contains_eager, which would reuse the join and
        # then depend on a join that exists only for ordering. With SKU ungrouped there is no
        # item_id to join on, and an inner join would discard every row.
        if grouped_sku:
            all_billing_events = all_billing_events.join(
                BillingItem, col(BillingItem.uuid) == col(billingevent_src.item_id)
            )

        # The aggregated branch has already folded credits in, and already applied row_filters
        # inside the sub-SELECT. Only the raw one does either out here.
        if time_aggregation is None:
            all_billing_events = all_billing_events.outerjoin(
                charged, charged.c.billing_event_id == col(billingevent_src.uuid)
            ).where(*row_filters)

        query = all_billing_events.order_by(*(element.column for element in order_key)).limit(limit)

        # Overlap with [start, end), for an event and a period alike.
        range_filters: list[Any] = []

        if lower is not None:
            range_filters.append(event_end_col > lower)

        if upper is not None:
            range_filters.append(event_start_col < upper)

        # Redundant with the overlap test, and there for the index: the end of a period is only
        # the second column of its aggregate index, and this bounds the first.
        if period_first is not None:
            range_filters.append(event_start_col >= period_first)

        query = query.where(*range_filters)

        if after is not None:
            # Equivalent to session.get(cls, after), but works when billingevent_src is an alias.
            lookup = select(billingevent_src).where(event_uuid == after)

            # An aggregated lookup without the range would total every period in the table to
            # find one row. With it, the bounds reach the aggregate index as they do for the
            # page, and a cursor from a read of another range is not found. A raw lookup is a
            # primary key probe either way, so it is left as it was.
            if time_aggregation is not None:
                lookup = lookup.where(*range_filters)

            after_be = session.execute(lookup).scalar_one_or_none()

            if after_be is None:
                raise AfterBillingEventNotFound(f"No records matching after={after} found")

            # Everything strictly after `after_be` in the ordering above, plus a redundant bound
            # on the leading column that lets PostgreSQL use the index for it.
            query = query.where(
                event_start_col >= after_be.event_start,
                _strictly_after(order_key, after_be),
            )

        return (UsageRow(row[0], Decimal(row.credits or 0)) for row in session.execute(query))

    @classmethod
    def find_uncharged_events(
        cls,
        session: Session,
        *,
        start: datetime | None = None,
        end: datetime | None = None,
        workspace: str | None = None,
        sku: str | None = None,
        after: UUID | None = None,
        limit: int = 1_000,
    ) -> Sequence[Self]:
        """Events carrying no original debit, in primary key order, each with its item loaded.

        An event is uncharged when no ledger row references it as an original debit, which is
        the condition `record_usage_debit`'s partial unique index enforces. What this returns
        is therefore exactly the set that insert would accept, so a caller charging as it goes
        cannot double-charge even if it is run twice.

        Arises when messages were consumed before any policy was loaded: `_charge_event`
        records the event, logs, and returns without a debit, and nothing revisits it (T5,
        D10). The usage reads coalesce the missing ledger row to zero, so an uncharged event
        is indistinguishable from a free one until it is charged.

        `start` and `end` bound `event_start`, which is the instant pricing resolves a policy
        for. `find_billing_events` bounds `event_end` instead, because a usage read is about
        windows that have closed; the two are deliberately different.

        Paged on `uuid` rather than on OFFSET, because a caller that charges as it reads
        removes rows from the result set as it goes, and an offset would then step over the
        rows that moved up behind them. Pass the last row's `uuid` back as `after`.

        The primary key rather than `event_start`, which would be the natural order, because
        nothing indexes `event_start` alone: ordering on it costs a sequential scan and a sort
        of the whole table per page, where the primary key index stops as soon as the page is
        full. A backfill does not need chronological order - each debit records the event's
        own `occurred_at` however it was reached.
        """
        already_charged = (
            select(col(CreditLedgerTransaction.uuid))
            .where(
                col(CreditLedgerTransaction.billing_event_id) == col(cls.uuid),
                col(CreditLedgerTransaction.correction_batch_id).is_(None),
                col(CreditLedgerTransaction.transaction_type) == TransactionType.DEBIT,
            )
            .exists()
        )

        query = (
            select(cls)
            # The caller reads item.sku on every row to price it, so without this each row
            # costs a query of its own.
            .options(selectinload(cls.item))  # pyright: ignore[reportArgumentType]
            .where(~already_charged)
            .order_by(col(cls.uuid))
            .limit(limit)
        )

        if start is not None:
            query = query.where(col(cls.event_start) >= start)

        if end is not None:
            query = query.where(col(cls.event_start) < end)

        if workspace is not None:
            query = query.where(col(cls.workspace) == workspace)

        if sku is not None:
            query = query.join(BillingItem, col(BillingItem.uuid) == col(cls.item_id)).where(
                col(BillingItem.sku) == sku
            )

        if after is not None:
            query = query.where(col(cls.uuid) > after)

        return session.execute(query).scalars().all()

    @classmethod
    def find_latest_billing_event(
        cls,
        session: Session,
        workspace: str | None,
        sku: str | None,
    ) -> Self | None:
        """Returns the most recent BillingEvent, optionally constrained by workspace and item."""
        query = select(cls).order_by(col(cls.event_end).desc()).limit(1)

        if workspace is not None:
            query = query.where(col(cls.workspace) == workspace)

        if sku is not None:
            query = query.join(BillingItem).where(col(BillingItem.sku) == sku)

        return session.execute(query).scalar_one_or_none()

    @classmethod
    def insert_from_message(cls, session: Session, msg: eodhp_utils.pulsar.messages.BillingEvent) -> UUID | None:
        """Adds a new BillingEvent to the DB based on a Pulsar message.

        Deals with duplicated UUIDs by ignoring the second message and returning None.
        """
        result = session.execute(
            insert(cls)
            .values(
                uuid=UUID(str(msg.uuid)),
                event_start=datetime_default_to_utc(datetime.fromisoformat(str(msg.event_start))),
                event_end=datetime_default_to_utc(datetime.fromisoformat(str(msg.event_end))),
                item_id=select(col(BillingItem.uuid)).where(col(BillingItem.sku) == msg.sku).scalar_subquery(),
                user=UUID(str(msg.user)) if msg.user else None,
                workspace=msg.workspace,
                quantity=msg.quantity,
            )
            .on_conflict_do_nothing(index_elements=["uuid"])
            .returning(col(BillingEvent.uuid))
        )

        return result.scalar_one_or_none()

    def __repr__(self) -> str:
        return (
            "BillingEvent("
            + f"{self.uuid=}, "
            + f"{self.event_start=}, "
            + f"{self.event_end=}, "
            + f"{self.item_id=}, "
            + f"{self.user=}, "
            + f"{self.workspace=}, "
            + f"{self.quantity=})"
        )


class BillableResourceConsumptionRateSample(SQLModel, table=True):
    """A consumption rate sample is a point-in-time sample of the rate at which a user is consuming a
    billed-for resources, typically storage but it could be any other resource where the time it's
    held for is the basis for the charge.

    For example, if we measure storage use at 8GB then the consumption rate sample would be
    '8GB-seconds per second'. The billable resource is measured in GB-seconds, and every second 8
    of them are consumed.

    Samples are used to generate estimated BillingEvents periodically by, effectively, interpolating
    between samples and integrating.

    If we go for a separate billing system for non-transient items such as storage, this table can go.
    """

    __tablename__ = "billing_resource_consumption_rate_sample"  # pyright: ignore[reportAssignmentType]

    uuid: UUID = SQLModelField(default_factory=uuid4, primary_key=True)

    # Typically this is the end of the sampling process, although we pretend here that it was
    # instantaneous.
    sample_time: datetime = aware_timestamp(index=True)

    item_id: UUID = SQLModelField(foreign_key="billing_item.uuid")

    # This is None for, for example, workspace storage.
    user: UUID | None = SQLModelField(default=None)
    workspace: str

    # The units of this are defined in the BillingItem and divided by seconds.
    # eg, storage consumption is measured in GB-seconds, so this is in GB.
    rate: float

    item: BillingItem = Relationship()

    @property
    def sample_time_utc(self) -> datetime:
        return as_utc(self.sample_time)

    __table_args__ = (
        Index(
            "billableresourceconsumptionratesample_workspace_time_index",
            "workspace",
            "sample_time",
        ),
    )

    @classmethod
    def insert_from_message(
        cls, session: Session, msg: eodhp_utils.pulsar.messages.BillingResourceConsumptionRateSample
    ) -> UUID | None:
        result = session.execute(
            insert(cls)
            .values(
                uuid=UUID(str(msg.uuid)),
                sample_time=datetime_default_to_utc(datetime.fromisoformat(str(msg.sample_time))),
                item_id=(select(col(BillingItem.uuid)).where(col(BillingItem.sku) == msg.sku).scalar_subquery()),
                user=UUID(str(msg.user)) if msg.user else None,
                workspace=msg.workspace,
                rate=msg.rate,
            )
            .on_conflict_do_nothing(index_elements=["uuid"])
            .returning(col(cls.uuid))
        )

        return result.scalar_one_or_none()

    @classmethod
    def find_data_for_interval(
        cls, session: Session, workspace: str, sku: str, start: datetime, end: datetime
    ) -> Sequence[Self]:
        """The samples covering an interval: the last one before it, those inside it, and the
        first one after it. The bracketing samples are what make interpolation possible.
        """
        item_subquery = select(col(BillingItem.uuid)).where(col(BillingItem.sku) == sku).scalar_subquery()
        last_before_start = (
            select(cls)
            .where(col(cls.item_id) == item_subquery)
            .where(col(cls.workspace) == workspace)
            .where(col(cls.sample_time) <= start)
            .order_by(col(cls.sample_time).desc())
            .limit(1)
        )
        first_after_end = (
            select(cls)
            .where(col(cls.item_id) == item_subquery)
            .where(col(cls.workspace) == workspace)
            .where(col(cls.sample_time) >= end)
            .order_by(col(cls.sample_time))
            .limit(1)
        )
        in_period = (
            select(cls)
            .where(col(cls.item_id) == item_subquery)
            .where(col(cls.workspace) == workspace)
            .where(col(cls.sample_time) > start)
            .where(col(cls.sample_time) < end)
        )

        query = select(cls).from_statement(
            union(last_before_start, first_after_end, in_period).order_by("sample_time")
        )
        return session.execute(query).scalars().all()

    @classmethod
    def calculate_consumption_for_interval(
        cls, session: Session, workspace: str, sku: str, start: datetime, end: datetime
    ) -> float | None:
        """This calculates estimated consumption within a time interval, using linear interpolation
        to estimate consumption rates from samples and then (effectively) integrating.

        It's assumed that the resource did not exist (zero consumption rate) before the first
        sample and after the last sample. Callers should endeavour not to call this for an interval
        until sample collection has got as far as at least one sample after the end of the
        interval. If no sample exists after the end of the interval then, if one is later
        collected, the answer given by this method will change.

        The arithmetic is in accounting_service.consumption, which owns no database.
        """
        samples = cls.find_data_for_interval(session, workspace, sku, start, end)

        return estimate_consumption(
            [RateSample(at=sample.sample_time_utc, rate=sample.rate) for sample in samples],
            ConsumptionWindow(start=start, end=end),
        )

    @classmethod
    def find_earliest(
        cls,
        session: Session,
        workspace: str | None,
        item_id: UUID | None,
    ) -> Self | None:
        """Returns the first observed sample for the given constraints."""
        query = select(cls).order_by(col(cls.sample_time)).limit(1)

        if workspace is not None:
            query = query.where(col(cls.workspace) == workspace)

        if item_id is not None:
            query = query.where(col(cls.item_id) == item_id)

        return session.execute(query).scalar_one_or_none()

    def __repr__(self) -> str:
        return (
            "BillableResourceConsumptionRateSample("
            + f"{self.uuid=}, "
            + f"{self.sample_time=}, "
            + f"{self.item_id=}, "
            + f"{self.user=}, "
            + f"{self.workspace=}, "
            + f"{self.rate=})"
        )


class TransactionType(StrEnum):
    """What kind of act a ledger row records.

    Adding a value later is straightforward; removing or renaming one needs a replacement type
    and a swap of every column using it, so the value set is worth choosing deliberately.
    """

    DEBIT = "debit"
    GRANT = "grant"
    REVERSAL = "reversal"


class CreditLedgerTransaction(SQLModel, table=True):
    """One movement of credits: a usage debit, an admin grant, or a correction.

    Append-only. A correction is a new row referencing the one it corrects. So concurrent
    debits never contend for a row, a balance needs no lock and no mutable total, and every row
    records what was actually charged at the time - which is what lets a period be re-priced
    without destroying that record.
    """

    __tablename__ = "credit_ledger_transaction"  # pyright: ignore[reportAssignmentType]

    uuid: UUID = SQLModelField(default_factory=uuid4, primary_key=True)

    workspace: str

    # Denormalised from the billing event rather than joined through it. Per-user budgets
    # and the per-user usage filter both need it, and a grant has no billing event to join
    # through, so under a join every grant would have no user at all. Null on a grant marks it
    # as belonging to the whole workspace pool.
    user: UUID | None = SQLModelField(default=None)

    transaction_type: TransactionType = pg_enum(TransactionType, "transaction_type")

    credits: Decimal

    # Set for a usage debit and for a correction of one. Null for a grant, which prices nothing
    # and meters nothing.
    billing_event_id: UUID | None = SQLModelField(default=None, foreign_key="billing_event.uuid")
    item_id: UUID | None = SQLModelField(default=None, foreign_key="billing_item.uuid")
    quantity: float | None = SQLModelField(default=None)

    # How this was priced: a reference to the policy, not a copy of its numbers, so the charge
    # can be recomputed rather than merely re-read. Nullable because a grant is not priced, and
    # a non-null column would have to be filled with a policy that did not apply to it. The
    # invariant that does hold is the `debit_is_priced` constraint below.
    policy_id: UUID | None = SQLModelField(default=None, foreign_key="pricing_policy.uuid")
    category: str | None = SQLModelField(default=None)

    # Period filters want when the usage happened; audit and reconciliation want when this
    # service learned of it. A backfilled event carries an old `occurred_at` and a recent
    # `recorded_at`, and one column cannot answer both.
    occurred_at: datetime = aware_timestamp()
    recorded_at: datetime = aware_timestamp(default=func.now())

    # Corrections. `correction_batch_id` has no foreign key yet - adds the
    # `correction_batch` table and the constraint with it - but the column exists now because
    # the idempotency index below tests it.
    reverses_id: UUID | None = SQLModelField(default=None, foreign_key="credit_ledger_transaction.uuid")
    correction_batch_id: UUID | None = SQLModelField(default=None)

    # The hub_admin responsible for a grant or a correction. Null on a usage debit.
    created_by: UUID | None = SQLModelField(default=None)
    reason: str | None = None

    item: BillingItem | None = Relationship()
    policy: PricingPolicy | None = Relationship()

    @property
    def occurred_at_utc(self) -> datetime:
        return as_utc(self.occurred_at)

    @property
    def recorded_at_utc(self) -> datetime:
        return as_utc(self.recorded_at)

    __table_args__ = (
        # One original debit per billing event, while still allowing correction rows against
        # that same event: a plain unique constraint on billing_event_id would block re-pricing
        # entirely.
        #
        # The WHERE clause is load-bearing in both directions. PostgreSQL treats NULLs as
        # distinct in a unique index, so without it correction rows would not be constrained at
        # all and original debits would not be protected from each other.
        Index(
            "credit_ledger_original_debit_index",
            "billing_event_id",
            unique=True,
            postgresql_where=text("correction_batch_id IS NULL AND transaction_type = 'debit'"),
        ),
        # Covering, so a workspace's balance is an index-only scan: settle_credit_status reads
        # it on every debit (T16).
        Index(
            "credit_ledger_workspace_recorded_index",
            "workspace",
            "recorded_at",
            postgresql_include=["credits"],
        ),
        # A debit is priced, so it has a policy and a category. Stated as a rule about debits
        # rather than as an equivalence with "is a grant", because a reversal of a debit carries
        # the original's policy while a reversal of a grant would carry none.
        CheckConstraint(
            "transaction_type <> 'debit' OR (policy_id IS NOT NULL AND category IS NOT NULL)",
            name="debit_is_priced",
        ),
    )

    @classmethod
    def record_usage_debit(
        cls,
        session: Session,
        event: "BillingEvent",
        priced: PricedUsage,
        policy_id: UUID,
    ) -> UUID | None:
        """Charge a billing event, or return None if it has already been charged.

        The charge arrives positive from `price_usage` and is stored negated.

        Idempotent through the partial unique index rather than through a prior SELECT.
        Checking first and inserting second leaves a race between the two, and this runs on a
        consumer that can redeliver a message and be restarted mid-transaction, so
        `on_conflict_do_nothing` collapses both into one statement the database arbitrates.

        `BillingEvent.insert_from_message` deduplicates on the message UUID; this protects
        against the same stored event being priced twice.

        Does not commit, so the event and its debit land together or not at all.
        """
        result = session.execute(
            insert(cls)
            .values(
                workspace=event.workspace,
                user=event.user,
                transaction_type=TransactionType.DEBIT,
                credits=-priced.credits,
                billing_event_id=event.uuid,
                item_id=event.item_id,
                quantity=priced.quantity,
                policy_id=policy_id,
                category=priced.category,
                occurred_at=event.event_start_utc,
            )
            .on_conflict_do_nothing(
                index_elements=["billing_event_id"],
                index_where=text("correction_batch_id IS NULL AND transaction_type = 'debit'"),
            )
            .returning(col(cls.uuid))
        )

        return result.scalar_one_or_none()

    @classmethod
    def record_grant(
        cls,
        session: Session,
        workspace: str,
        credits: Decimal,
        reason: str,
        created_by: UUID | None = None,
        occurred_at: datetime | None = None,
        uuid: UUID | None = None,
    ) -> Self:
        """Add credits to a workspace's pool.

        Positive, and carrying no policy or category: a grant is not priced. `user` is left
        null, which marks the grant as belonging to the whole workspace rather than to one
        member.

        `reason` is required. A grant is a privileged write with no payment behind it, so
        the audit log has nothing to show but the reason somebody gave.

        Not idempotent: two identical grants are two grants, because unlike a redelivered
        billing event there is no natural key saying they are the same act. A caller that has
        one passes it as `uuid`; `grant_credits` does, and turns a repeat into a no-op.

        Does not commit.
        """
        transaction = cls(
            uuid=uuid or uuid4(),
            workspace=workspace,
            transaction_type=TransactionType.GRANT,
            credits=credits,
            reason=reason,
            created_by=created_by,
            occurred_at=occurred_at or datetime.now(UTC),
        )

        session.add(transaction)
        session.flush()

        return transaction

    @classmethod
    def balance(cls, session: Session, workspace: str, user: UUID | None = None) -> Decimal:
        """The workspace's credit balance, or one user's net spend within it.

        The latest snapshot plus every row recorded after it. With no snapshot stored this reads
        the whole ledger and is still correct, which is what lets a snapshot be rebuilt or
        discarded at any time.

        The delta is taken on `recorded_at`, never `occurred_at`. A backfilled event carries an
        old `occurred_at`, so on that column it would fall after the snapshot's cut and also
        outside the delta, and vanish from the balance.

        Passing `user` gives that user's net spend against the shared pool rather than an
        allowance of their own: grants carry no user, so they are not in the sum.
        """
        snapshot = CreditBalanceSnapshot.latest(session, workspace, user)
        opening = snapshot.balance if snapshot else Decimal(0)

        delta = select(func.coalesce(func.sum(col(cls.credits)), Decimal(0))).where(col(cls.workspace) == workspace)

        if snapshot:
            delta = delta.where(col(cls.recorded_at) > snapshot.as_of_utc)

        if user is not None:
            delta = delta.where(col(cls.user) == user)

        return opening + session.execute(delta).scalar_one()

    @classmethod
    def find_transaction(cls, session: Session, uuid_: UUID, workspace: str | None = None) -> Self | None:
        """One transaction, with everything needed to explain the charge loaded.

        The policy comes with its rates and multipliers, because the explanation recomputes the
        charge rather than reading it back: the row stores the quantity, the policy and the
        resolved category but not the rate or the multiplier.

        `workspace` scopes the lookup. A transaction UUID is not a capability, so an endpoint
        under /workspaces/{workspace}/ must not hand back a row belonging to another workspace
        merely because the UUID was right.
        """
        query = (
            select(cls)
            .options(
                selectinload(cls.item),  # pyright: ignore[reportArgumentType]
                selectinload(cls.policy).options(  # pyright: ignore[reportArgumentType]
                    *_policy_load_options()
                ),
            )
            .where(col(cls.uuid) == uuid_)
        )

        if workspace is not None:
            query = query.where(col(cls.workspace) == workspace)

        return session.execute(query).scalars().first()

    @classmethod
    def find_transactions(
        cls,
        session: Session,
        workspace: str,
        transaction_type: TransactionType | None = None,
        start: datetime | None = None,
        end: datetime | None = None,
        after: UUID | None = None,
        limit: int = 100,
    ) -> Iterator[Self]:
        """The workspace's ledger, newest first, for the API.

        Every row as stored, including reversals: this is the ledger rather than a usage
        total, and a correction is a movement a reader can see in their balance. The usage
        endpoints net a reversal against the charge it corrects and show neither (D12).

        Ordered on `recorded_at` like `recent_transactions`, so a backfilled event appears at
        the top rather than buried at its occurrence date. `start` and `end` filter on
        `occurred_at`, which is what a date picker means.

        For paging, `after` is the UUID of the last transaction on the previous page. The
        ordering is total - `(recorded_at, uuid)` descending - so a row is never skipped or
        repeated across pages.

        `policy` is loaded because the response explains a charge. `recent_transactions` is
        the CLI's narrower read and loads only `item`.
        """
        query = (
            select(cls)
            .options(
                selectinload(cls.item),  # pyright: ignore[reportArgumentType]
                selectinload(cls.policy).options(  # pyright: ignore[reportArgumentType]
                    *_policy_load_options()
                ),
            )
            .where(col(cls.workspace) == workspace)
            .order_by(col(cls.recorded_at).desc(), col(cls.uuid).desc())
            .limit(limit)
        )

        if transaction_type is not None:
            query = query.where(col(cls.transaction_type) == TransactionType(transaction_type))

        if start is not None:
            query = query.where(col(cls.occurred_at) >= start)

        if end is not None:
            query = query.where(col(cls.occurred_at) < end)

        if after is not None:
            after_row = session.execute(
                select(cls).where(col(cls.uuid) == after, col(cls.workspace) == workspace)
            ).scalar_one_or_none()

            if after_row is None:
                raise AfterTransactionNotFound(f"No transaction matching after={after} found")

            # Strictly after `after_row` in the descending order above, spelled out as a
            # lexicographic comparison for the same reason as in `find_billing_events`.
            query = query.where(
                col(cls.recorded_at) <= after_row.recorded_at,
                or_(
                    col(cls.recorded_at) < after_row.recorded_at,
                    and_(
                        col(cls.recorded_at) == after_row.recorded_at,
                        col(cls.uuid) < after,
                    ),
                ),
            )

        return iter(session.execute(query).scalars().all())

    @classmethod
    def recent_transactions(cls, session: Session, workspace: str, limit: int = 50) -> Sequence[Self]:
        """The workspace's most recent transactions, newest first.

        Ordered on `recorded_at`, the order they were written rather than the order the usage
        happened in, so a backfilled event appears at the top where it can be noticed.

        For the admin CLI. The API's ledger endpoint is a different query: it groups and
        nets, because an individual reversal must not appear there as an event of its own.
        """
        return (
            session.execute(
                select(cls)
                .options(selectinload(cls.item))  # pyright: ignore[reportArgumentType]
                .where(col(cls.workspace) == workspace)
                .order_by(col(cls.recorded_at).desc())
                .limit(limit)
            )
            .scalars()
            .all()
        )

    def __repr__(self) -> str:
        return (
            "CreditLedgerTransaction("
            + f"{self.uuid=}, "
            + f"{self.workspace=}, "
            + f"{self.transaction_type=}, "
            + f"{self.credits=}, "
            + f"{self.occurred_at=})"
        )


class CreditBalanceSnapshot(SQLModel, table=True):
    """A workspace's balance as at one instant, so a balance read need not sum every row.

    An optimisation and not a source of truth: the ledger alone always gives the right answer,
    so a snapshot can be rebuilt or thrown away at any time. Nothing writes one yet. What this
    table buys is a cheap balance for the budget checks that run on every billing event.

    `as_of` is compared against `recorded_at`, never `occurred_at`. A backfilled event carries
    an old `occurred_at`, and on that column it would be counted in neither the snapshot nor
    the delta.

    Keyed on workspace and user the same way budgets are. A null `user` is the whole-pool total
    that the balance endpoint reads; a row naming a user serves a per-user threshold check. The
    surrogate primary key is because a primary key column cannot be null.

    Uniqueness is two partial unique indexes rather than one constraint, because PostgreSQL
    counts two null users as different values and would let one instant be snapshotted twice.
    `UNIQUE NULLS NOT DISTINCT` says so in one line and is what this used to declare, but it
    is PostgreSQL 15 and deployed databases are 14. The pair says the same thing on both:
    one index covers the rows naming a user, the other the whole-pool rows, where the null is
    the key rather than a value in it.

    Whatever writes a snapshot must take `as_of` from the `recorded_at` of the newest row it
    included, not from the clock: `func.now()` is the transaction timestamp, so rows written
    together share it and a cut at that instant would drop all of them from the delta.
    """

    __tablename__ = "credit_balance_snapshot"  # pyright: ignore[reportAssignmentType]

    uuid: UUID = SQLModelField(default_factory=uuid4, primary_key=True)
    workspace: str
    user: UUID | None = SQLModelField(default=None)
    as_of: datetime = aware_timestamp()
    balance: Decimal

    __table_args__ = (
        Index(
            "credit_balance_snapshot_user_unique",
            "workspace",
            "user",
            "as_of",
            unique=True,
            postgresql_where=text('"user" IS NOT NULL'),
        ),
        Index(
            "credit_balance_snapshot_pool_unique",
            "workspace",
            "as_of",
            unique=True,
            postgresql_where=text('"user" IS NULL'),
        ),
        Index("credit_balance_snapshot_lookup_index", "workspace", "user", "as_of"),
    )

    @property
    def as_of_utc(self) -> datetime:
        return as_utc(self.as_of)

    @classmethod
    def latest(cls, session: Session, workspace: str, user: UUID | None = None) -> Self | None:
        """The most recent snapshot for this workspace, or for one user within it.

        `user=None` means the whole-pool row, which is not the same as "any user", so this
        matches IS NULL rather than leaving the filter off.
        """
        by_user = col(cls.user) == user if user is not None else col(cls.user).is_(None)

        return (
            session.execute(
                select(cls)
                .where(col(cls.workspace) == workspace)
                .where(by_user)
                .order_by(col(cls.as_of).desc())
                .limit(1)
            )
            .scalars()
            .first()
        )


class CreditStatusTransition(SQLModel, table=True):
    """One change of a workspace's credit status, and the outbox row that announces it.

    Append-only. The latest row for a workspace is its current status, so the database holds no
    second copy of it (ADR 0002). Written by `settle_credit_status` in the same transaction as
    the change that caused it, with `published_at` empty until the relay sends it.
    """

    __tablename__ = "credit_status_transition"  # pyright: ignore[reportAssignmentType]

    uuid: UUID = SQLModelField(default_factory=uuid4, primary_key=True)
    workspace: str
    status: CreditStatus = pg_enum(CreditStatus, "credit_status")
    previous_status: CreditStatus = pg_enum(CreditStatus, "credit_status")
    # The balance and allowance the status was worked out from. The allowance is null when it
    # was unlimited.
    balance: Decimal
    allowance: Decimal | None = SQLModelField(default=None)
    # clock_timestamp(), as on the allowance histories. Transitions for one workspace are
    # recorded under its advisory lock, so they cannot tie with each other.
    recorded_at: datetime = aware_timestamp(default=func.clock_timestamp())
    published_at: datetime | None = SQLModelField(
        default=None,
        sa_type=TIMESTAMP(timezone=True),  # pyright: ignore[reportArgumentType]
    )
    # Set by `billing-admin resend-status` and cleared when the relay sends the row again. Kept
    # apart from `published_at`, so that still says when the transition was first published (P9).
    resend_requested_at: datetime | None = SQLModelField(
        default=None,
        sa_type=TIMESTAMP(timezone=True),  # pyright: ignore[reportArgumentType]
    )

    __table_args__ = (
        Index("credit_status_transition_workspace_recorded_index", "workspace", "recorded_at"),
        # The relay's poll, every few seconds: only the rows it has still to send.
        Index(
            "credit_status_transition_due_index",
            "recorded_at",
            postgresql_where=text("published_at IS NULL OR resend_requested_at IS NOT NULL"),
        ),
        CheckConstraint("status <> previous_status", name="is_a_change"),
        CheckConstraint("allowance >= 0", name="allowance_is_not_negative"),
    )

    @property
    def at(self) -> datetime:
        """When the service recorded the transition: the message contract's `at`."""
        return as_utc(self.recorded_at)

    @classmethod
    def latest(cls, session: Session, workspace: str) -> Self | None:
        return session.execute(
            select(cls).where(col(cls.workspace) == workspace).order_by(col(cls.recorded_at).desc()).limit(1)
        ).scalar_one_or_none()

    @classmethod
    def due(cls, session: Session) -> Sequence[Self]:
        """The transitions the relay has to send: unpublished, or asked to be resent. Oldest first."""
        return (
            session.execute(
                select(cls)
                .where(or_(col(cls.published_at).is_(None), col(cls.resend_requested_at).is_not(None)))
                .order_by(col(cls.recorded_at))
            )
            .scalars()
            .all()
        )

    def mark_published(self, at: datetime) -> None:
        """Record that the relay sent this transition. A resend keeps the first `published_at`."""
        if self.published_at is None:
            self.published_at = at
        self.resend_requested_at = None

    @classmethod
    def request_resend(cls, session: Session, workspaces: Iterable[str] | None = None) -> Sequence[Self]:
        """Ask the relay to send the latest transition of each workspace again (P9, P10).

        With no workspaces, every workspace with a transition. Records no new transition. Returns
        the transitions marked, one per workspace that has one.
        """
        latest = select(cls).distinct(col(cls.workspace)).order_by(col(cls.workspace), col(cls.recorded_at).desc())
        if workspaces is not None:
            latest = latest.where(col(cls.workspace).in_(list(workspaces)))

        transitions = session.execute(latest).scalars().all()
        now = datetime.now(UTC)
        for transition in transitions:
            transition.resend_requested_at = now
        session.flush()

        return transitions


# Namespaces the per-workspace advisory lock, so it cannot collide with another feature's
# advisory locks. PostgreSQL's two-key form takes two int4s; the second is hashtext(workspace).
# Two workspaces whose names hash alike share a lock, which serialises them needlessly but
# safely.
_CREDIT_STATUS_LOCK = 0x7416


def lock_workspace(session: Session, workspace: str) -> None:
    """Take the per-workspace advisory lock, held until the transaction ends.

    `settle_credit_status` takes it, and so does any writer that must read and then write a
    workspace's state without another writer in between. Taking it twice in one transaction is
    harmless.
    """
    session.execute(select(func.pg_advisory_xact_lock(_CREDIT_STATUS_LOCK, func.hashtext(workspace))))


def settle_credit_status(session: Session, workspaces: Iterable[str]) -> list[CreditStatusTransition]:
    """Record a transition for each workspace whose credit status has changed, and return them.
    Does not commit.

    Every writer of a balance or an allowance calls this before it commits, passing each
    workspace it touched (ADR 0003).

    The per-workspace advisory lock is held until the transaction ends. It is taken before the
    balance and the latest status are read, so under READ COMMITTED a second writer waits for
    the first to commit and then reads what it wrote: two transactions that together cross a
    line record exactly one transition (S12). Workspaces are locked in sorted order, so two
    writers that touch the same workspaces cannot deadlock.
    """
    recorded: list[CreditStatusTransition] = []

    for workspace in sorted(set(workspaces)):
        lock_workspace(session, workspace)

        balance = CreditLedgerTransaction.balance(session, workspace)
        allowance = AllowanceOverrideChange.effective(session, workspace).allowance
        status = credit_status(balance, allowance)

        latest = CreditStatusTransition.latest(session, workspace)
        previous = latest.status if latest is not None else INITIAL_STATUS

        if status != previous:
            transition = CreditStatusTransition(
                workspace=workspace,
                status=status,
                previous_status=previous,
                balance=balance,
                allowance=allowance,
            )
            session.add(transition)
            session.flush()
            recorded.append(transition)

    return recorded


class GrantConflictError(ValueError):
    """A grant id that already names a ledger transaction other than the grant asked for."""


def _same_grant(existing: CreditLedgerTransaction, workspace: str, credits: Decimal, reason: str) -> bool:
    return (
        existing.transaction_type == TransactionType.GRANT
        and existing.workspace == workspace
        and existing.credits == credits
        and existing.reason == reason
    )


def grant_credits(
    session: Session,
    grant_id: UUID,
    workspace: str,
    credits: Decimal,
    reason: str,
    created_by: UUID | None = None,
) -> tuple[CreditLedgerTransaction, bool]:
    """Grant credits under a caller-chosen id, once, and settle the workspace's credit status.

    Returns the grant and whether this call recorded it. If `grant_id` already names a grant of
    the same credits to the same workspace for the same reason, that grant is returned and
    nothing is written, so a retried request grants once. If it names any other transaction,
    raises `GrantConflictError`. Does not commit.

    The id is the ledger row's primary key, so two concurrent grants under one id cannot both
    land: the second insert waits for the first to commit, fails inside its savepoint, and
    re-reads what the first wrote.
    """

    def existing() -> CreditLedgerTransaction | None:
        return session.execute(
            select(CreditLedgerTransaction).where(col(CreditLedgerTransaction.uuid) == grant_id)
        ).scalar_one_or_none()

    found = existing()

    if found is None:
        try:
            with session.begin_nested():
                transaction = CreditLedgerTransaction.record_grant(
                    session,
                    workspace=workspace,
                    credits=credits,
                    reason=reason,
                    created_by=created_by,
                    uuid=grant_id,
                )
        except IntegrityError:
            session.expire_all()
            found = existing()
            if found is None:
                raise
        else:
            settle_credit_status(session, [workspace])
            return transaction, True

    if not _same_grant(found, workspace, credits, reason):
        raise GrantConflictError(f"Grant id {grant_id} already names a different ledger transaction")

    return found, False


def credit_status_transitions(session: Session, workspace: str) -> Sequence[CreditStatusTransition]:
    """Every transition recorded for the workspace, oldest first."""
    return (
        session.execute(
            select(CreditStatusTransition)
            .where(col(CreditStatusTransition.workspace) == workspace)
            .order_by(col(CreditStatusTransition.recorded_at))
        )
        .scalars()
        .all()
    )


class WorkspaceSummary(NamedTuple):
    """One workspace as the hub-admin list reports it (T23).

    `category` is resolved by the same rule as charging (`RateCard.multiplier_for`);
    `assigned_category` is the assignment as stored, so a mistyped one stays visible.
    """

    workspace: str
    account: UUID | None
    category: str | None
    assigned_category: str | None
    balance: Decimal
    total_granted: Decimal
    allowance: Decimal | None
    allowance_source: AllowanceSource
    status: CreditStatus
    status_since: datetime | None


class CreditStanding(NamedTuple):
    """Where a workspace stands for the pages: its allowance and its credit status (stage 5).

    `status_since` is when the latest transition was recorded, or None if the workspace has none
    and so has been in credit all along.
    """

    allowance: Decimal | None
    allowance_source: AllowanceSource
    status: CreditStatus
    status_since: datetime | None

    @classmethod
    def of(
        cls, effective: EffectiveAllowance, status: CreditStatus | None, recorded_at: datetime | None
    ) -> "CreditStanding":
        return cls(
            allowance=effective.allowance,
            allowance_source=effective.source,
            status=status if status is not None else INITIAL_STATUS,
            status_since=as_utc(recorded_at) if recorded_at is not None else None,
        )


def credit_standing(session: Session, workspace: str) -> CreditStanding:
    """The workspace's allowance and credit status, as the balance read reports them."""
    latest = CreditStatusTransition.latest(session, workspace)

    return CreditStanding.of(
        AllowanceOverrideChange.effective(session, workspace),
        latest.status if latest is not None else None,
        latest.recorded_at if latest is not None else None,
    )


def workspace_summaries(session: Session, at: datetime) -> list[WorkspaceSummary]:
    """Every known workspace with its account, category, balance and net grants, sorted by name.

    One statement for the lot rather than `CreditLedgerTransaction.balance` per workspace, which
    costs two queries each. The balance follows the same rule: the latest whole-pool snapshot,
    plus every row recorded after it.

    `total_granted` is grants less the reversals of grants, so a clawback reduces it. A reversal
    of a debit is a usage correction and is left out. Only one level is followed: a reversal of
    a reversal of a grant is not counted, which assumes reversals are never chained. Nothing
    writes reversals yet and the schema does not forbid chains, so revisit this if one does.

    `at` resolves the policy that each workspace's category is resolved against.
    """
    known = WorkspaceAccount.known_workspaces_query().subquery()

    snapshot = (
        select(
            col(CreditBalanceSnapshot.workspace).label("workspace"),
            col(CreditBalanceSnapshot.as_of).label("as_of"),
            col(CreditBalanceSnapshot.balance).label("balance"),
        )
        .where(col(CreditBalanceSnapshot.user).is_(None))
        .distinct(col(CreditBalanceSnapshot.workspace))
        .order_by(col(CreditBalanceSnapshot.workspace), col(CreditBalanceSnapshot.as_of).desc())
        .cte("latest_snapshot")
    )

    # One pass over the ledger gives both sums. The self-join finds what a reversal reverses,
    # and is to at most one row, so it cannot repeat a row into either sum.
    ledger = CreditLedgerTransaction
    reversed_row = aliased(CreditLedgerTransaction)
    after_snapshot = or_(snapshot.c.as_of.is_(None), col(ledger.recorded_at) > snapshot.c.as_of)
    is_grant = or_(
        col(ledger.transaction_type) == TransactionType.GRANT,
        col(reversed_row.transaction_type) == TransactionType.GRANT,
    )
    movements = (
        select(
            col(ledger.workspace).label("workspace"),
            func.sum(col(ledger.credits)).filter(after_snapshot).label("delta"),
            func.sum(col(ledger.credits)).filter(is_grant).label("granted"),
        )
        .outerjoin(reversed_row, col(ledger.reverses_id) == col(reversed_row.uuid))
        .outerjoin(snapshot, snapshot.c.workspace == col(ledger.workspace))
        .group_by(col(ledger.workspace))
        .subquery()
    )

    # The latest override change and the latest transition, one row per workspace each. The
    # override is resolved against the default in Python, by the same rule as the allowance
    # read (`effective_allowance`), rather than restated in SQL.
    override = AllowanceOverrideChange
    latest_override = (
        select(col(override.workspace), col(override.kind), col(override.allowance))
        .distinct(col(override.workspace))
        .order_by(col(override.workspace), col(override.recorded_at).desc())
        .subquery()
    )
    transition = CreditStatusTransition
    latest_transition = (
        select(col(transition.workspace), col(transition.status), col(transition.recorded_at))
        .distinct(col(transition.workspace))
        .order_by(col(transition.workspace), col(transition.recorded_at).desc())
        .subquery()
    )

    rows = session.execute(
        select(
            known.c.workspace,
            col(WorkspaceAccount.account),
            col(WorkspaceCategory.category),
            func.coalesce(snapshot.c.balance, 0) + func.coalesce(movements.c.delta, 0),
            func.coalesce(movements.c.granted, 0),
            latest_override.c.kind,
            latest_override.c.allowance,
            latest_transition.c.status,
            latest_transition.c.recorded_at,
        )
        .select_from(known)
        .outerjoin(WorkspaceAccount, col(WorkspaceAccount.workspace) == known.c.workspace)
        .outerjoin(WorkspaceCategory, col(WorkspaceCategory.workspace) == known.c.workspace)
        .outerjoin(snapshot, snapshot.c.workspace == known.c.workspace)
        .outerjoin(movements, movements.c.workspace == known.c.workspace)
        .outerjoin(latest_override, latest_override.c.workspace == known.c.workspace)
        .outerjoin(latest_transition, latest_transition.c.workspace == known.c.workspace)
        .order_by(known.c.workspace)
    ).all()

    default = DefaultAllowanceChange.current(session)
    policy = PricingPolicy.resolve(session, at)
    rate_card = policy.rate_card() if policy else None

    return [
        WorkspaceSummary(
            workspace=workspace,
            account=account,
            category=rate_card.multiplier_for(category)[0] if rate_card else category,
            assigned_category=category,
            balance=balance,
            total_granted=granted,
            **CreditStanding.of(
                effective_allowance(
                    default,
                    OverrideChange(kind=kind, allowance=allowance) if kind is not None else None,
                ),
                status,
                status_since,
            )._asdict(),
        )
        for workspace, account, category, balance, granted, kind, allowance, status, status_since in rows
    ]
