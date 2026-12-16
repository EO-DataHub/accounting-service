"""Acceptance tests for T16 stage 7: the go-live sweep, `billing-admin settle`.

From docs/plans/credit-status-transitions.md, criteria G1-G3:

- G1. `billing-admin settle` without `--commit` prints the transitions it would record and
  records nothing.
- G2. `billing-admin settle --commit` records them. A second run records nothing.
- G3. `billing-admin settle` covers every workspace that `billing-admin workspaces` lists.

The tests at the end check that the sweep works a status out under the workspace's effective
allowance, an override or a changed default, as Behaviour says every status is worked out.

**How a status is made stale.** Every normal writer settles before it commits, so in normal
running nothing is out of date. The sweep is for balances written before the credit status code
existed. A test makes one by writing ledger rows with `CreditLedgerTransaction.record_grant` and
`record_usage_debit` directly, and not calling `settle_credit_status`. Where a test needs a
status recorded before the stale rows, it calls `settle_credit_status` itself, as a writer would
have.

A workspace known only through a usage table, its account mapping or its category has no ledger
rows and so a balance of 0, which is in credit, the same as a workspace with no transition. To
give the sweep something to correct there, the G3 tests record a transition to `in_allowance`
directly. The sweep must then record the move back to `in_credit`.

**How a transition is observed.** Through `credit_status_transitions(session, workspace)` in
`accounting_service.models`, read in a fresh session. The dry run's output is read only for what
G1 fixes: that a workspace that would change is named, with the status it would move to, on
one line, and that a workspace that would not change is not named with a status. The layout,
the wording and the exit code are not fixed by the plan, so they are not checked.

**Why each command runs inside a savepoint.** `billing-admin` opens its session on
`db.get_engine()`, which is pointed at the test's connection. That connection is already in a
transaction, and a session that joins it propagates a rollback to it unless the connection is in
a savepoint. A dry run that works out the transitions and then rolls them back would otherwise
roll back the test's own setup, and "nothing is recorded" would pass for the wrong reason. The
savepoint confines whatever the command commits or rolls back to the command.
"""

import io
import re
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, NamedTuple
from uuid import uuid4

import pytest
from click.testing import CliRunner, Result
from sqlalchemy import Connection
from sqlalchemy.orm import Session, sessionmaker

from accounting_service import db, models
from accounting_service.credit_status import CreditStatus
from accounting_service.models import (
    BillableResourceConsumptionRateSample,
    BillingEvent,
    BillingItem,
    CreditLedgerTransaction,
    CreditStatusTransition,
    PricingPolicy,
    WorkspaceAccount,
    WorkspaceCategory,
)
from accounting_service.pricing import PricedUsage
from dev import billing_admin

IN_CREDIT = "in_credit"
IN_ALLOWANCE = "in_allowance"
OVERDRAWN = "overdrawn"
STATUSES = (IN_CREDIT, IN_ALLOWANCE, OVERDRAWN)

# The default allowance at release, seeded by the migration (A9).
ALLOWANCE = Decimal(100)

REASON = "settle test"

SKU = "settle-test-sku"
CATEGORY = "standard"
POLICY_FROM = datetime(2025, 1, 1, tzinfo=UTC)
USAGE_AT = POLICY_FROM + timedelta(days=30)

# One credit per unit and a multiplier of 1.
CONFIG = f"""---
items:
  - sku: "{SKU}"
    name: "Settle test item"
    unit: "s"
pricing_policy:
  valid_from: "{POLICY_FROM.isoformat()}"
  default_category: {CATEGORY}
  reason: "settle tests"
  rates:
    - sku: {SKU}
      credits_per_unit: 1
  category_multipliers:
    - category: {CATEGORY}
      multiplier: 1
"""


class Transition(NamedTuple):
    previous_status: str
    status: str


# The CLI


@pytest.fixture
def billing_admin_cli(db_connection: Connection, monkeypatch: pytest.MonkeyPatch) -> Callable[..., Result]:
    """Run `billing-admin ARGS...` inside a savepoint of the test's transaction.

    See the module docstring for why the savepoint. COLUMNS is widened so that Rich, if the
    command uses it, does not wrap a workspace name or a status onto a line of its own.
    """
    monkeypatch.setattr(db, "get_engine", lambda: db_connection)
    monkeypatch.setenv("COLUMNS", "250")
    runner = CliRunner()

    def _run(*args: str) -> Result:
        savepoint = db_connection.begin_nested()
        try:
            return runner.invoke(billing_admin.cli, list(args), catch_exceptions=False)
        finally:
            if savepoint.is_active:
                savepoint.commit()

    return _run


@pytest.fixture
def settle(billing_admin_cli: Callable[..., Result]) -> Callable[..., Result]:
    """Run `billing-admin settle`, with any further arguments such as `--commit`."""
    return lambda *args: billing_admin_cli("settle", *args)


def succeeded(result: Result) -> None:
    """For the existing commands this module uses to set up, whose exit code is established."""
    assert result.exit_code == 0, result.output


def mentions(line: str, word: str) -> bool:
    """`word` appears in `line` as a whole name, not as part of a longer one."""
    return re.search(rf"(?<![\w-]){re.escape(word)}(?![\w-])", line) is not None


def lines_naming(output: str, workspace: str) -> list[str]:
    return [line for line in output.splitlines() if mentions(line, workspace)]


def assert_reported(output: str, workspace: str, status: str) -> None:
    """The dry run names `workspace` on a line that also names the status it would move to."""
    assert any(mentions(line, status) for line in lines_naming(output, workspace)), (
        f"no line names {workspace} with {status}:\n{output}"
    )


def assert_not_reported(output: str, workspace: str) -> None:
    """No line names `workspace` together with any status, so it is not reported as a transition."""
    reported = [line for line in lines_naming(output, workspace) if any(mentions(line, s) for s in STATUSES)]
    assert not reported, f"{workspace} is reported as a transition:\n{output}"


def reported_workspaces(output: str, candidates: list[str]) -> set[str]:
    """Which of `candidates` the output names on a line with a status."""
    return {
        workspace
        for workspace in candidates
        if any(any(mentions(line, s) for s in STATUSES) for line in lines_naming(output, workspace))
    }


# Reading what is recorded


@pytest.fixture
def recorded(db_session_factory: sessionmaker[Session]) -> Callable[[str], list[Any]]:
    """The workspace's recorded transitions, oldest first, read in a fresh session."""

    def _recorded(workspace: str) -> list[Any]:
        with db_session_factory() as session:
            return list(models.credit_status_transitions(session, workspace))

    return _recorded


def as_transitions(transitions: list[Any]) -> list[Transition]:
    return [Transition(t.previous_status, t.status) for t in transitions]


# Writing ledger rows without settling


@pytest.fixture
def item(db_session: Session) -> BillingItem:
    """The test SKU, rated at 1 credit per unit by a policy in force since January 2025."""
    db.insert_configuration(db_session, io.StringIO(CONFIG))
    db_session.commit()
    found = BillingItem.find_billing_item(db_session, SKU)
    assert found is not None
    return found


@pytest.fixture
def debit_unsettled(db_session: Session, item: BillingItem) -> Callable[[str, int], None]:
    """Debit `credits` from a workspace through a billing event and its usage debit, without
    settling its credit status."""
    policy = PricingPolicy.current(db_session)
    assert policy is not None

    def _debit(workspace: str, credits: int) -> None:
        event = BillingEvent(  # pyright: ignore[reportCallIssue]
            event_start=USAGE_AT,
            event_end=USAGE_AT + timedelta(hours=1),
            item_id=item.uuid,
            workspace=workspace,
            quantity=float(credits),
        )
        db_session.add(event)
        db_session.flush()
        priced = PricedUsage(
            sku=SKU,
            quantity=float(credits),
            credits_per_unit=Decimal(1),
            category=CATEGORY,
            multiplier=Decimal(1),
            credits=Decimal(credits),
        )
        assert CreditLedgerTransaction.record_usage_debit(db_session, event, priced, policy.uuid) is not None
        db_session.commit()

    return _debit


@pytest.fixture
def grant_unsettled(db_session: Session) -> Callable[[str, int], None]:
    """Grant `credits` to a workspace without settling its credit status."""

    def _grant(workspace: str, credits: int) -> None:
        CreditLedgerTransaction.record_grant(db_session, workspace=workspace, credits=Decimal(credits), reason=REASON)
        db_session.commit()

    return _grant


@pytest.fixture
def settled(db_session: Session) -> Callable[[str], None]:
    """Settle a workspace's credit status, as a writer does before it commits."""

    def _settle(workspace: str) -> None:
        models.settle_credit_status(db_session, [workspace])
        db_session.commit()

    return _settle


# The estate the G1 and G2 tests sweep


class Expected(NamedTuple):
    """What `settle --commit` should record for one workspace: its new transition, or None."""

    workspace: str
    transition: Transition | None
    balance: Decimal


TO_IN_ALLOWANCE = "settle-to-in-allowance"
TO_OVERDRAWN = "settle-to-overdrawn"
BACK_TO_IN_CREDIT = "settle-back-to-in-credit"
STAYS_IN_CREDIT = "settle-stays-in-credit"
STAYS_IN_ALLOWANCE = "settle-stays-in-allowance"

ESTATE = [
    Expected(TO_IN_ALLOWANCE, Transition(IN_CREDIT, IN_ALLOWANCE), Decimal(-40)),
    Expected(TO_OVERDRAWN, Transition(IN_CREDIT, OVERDRAWN), Decimal(-150)),
    Expected(BACK_TO_IN_CREDIT, Transition(IN_ALLOWANCE, IN_CREDIT), Decimal(60)),
    Expected(STAYS_IN_CREDIT, None, Decimal(70)),
    Expected(STAYS_IN_ALLOWANCE, None, Decimal(-60)),
]
CHANGING = [expected for expected in ESTATE if expected.transition is not None]
UNCHANGING = [expected for expected in ESTATE if expected.transition is None]
WORKSPACES = [expected.workspace for expected in ESTATE]


@pytest.fixture
def stale_estate(
    debit_unsettled: Callable[[str, int], None],
    grant_unsettled: Callable[[str, int], None],
    settled: Callable[[str], None],
    recorded: Callable[[str], list[Any]],
) -> None:
    """Five workspaces whose ledgers were written without settling:

    - one debited below zero within the allowance, with no transition recorded;
    - one debited past the allowance in one debit, with no transition recorded;
    - one recorded as in allowance, then granted back above zero without settling;
    - one granted and debited, still above zero;
    - one recorded as in allowance, then debited further but still within the allowance.
    """
    debit_unsettled(TO_IN_ALLOWANCE, 40)

    debit_unsettled(TO_OVERDRAWN, 150)

    debit_unsettled(BACK_TO_IN_CREDIT, 40)
    settled(BACK_TO_IN_CREDIT)
    grant_unsettled(BACK_TO_IN_CREDIT, 100)

    grant_unsettled(STAYS_IN_CREDIT, 100)
    debit_unsettled(STAYS_IN_CREDIT, 30)

    debit_unsettled(STAYS_IN_ALLOWANCE, 40)
    settled(STAYS_IN_ALLOWANCE)
    debit_unsettled(STAYS_IN_ALLOWANCE, 20)

    # The setup is what it claims to be: only the two settled workspaces have a transition.
    for workspace in (TO_IN_ALLOWANCE, TO_OVERDRAWN, STAYS_IN_CREDIT):
        assert recorded(workspace) == [], workspace
    for workspace in (BACK_TO_IN_CREDIT, STAYS_IN_ALLOWANCE):
        assert as_transitions(recorded(workspace)) == [(IN_CREDIT, IN_ALLOWANCE)], workspace


# G1


@pytest.mark.usefixtures("stale_estate")
def test_g1_the_dry_run_names_each_workspace_that_would_change_with_its_new_status(
    settle: Callable[..., Result],
) -> None:
    """G1. Without `--commit`, the output names each workspace whose status would change, with
    the status it would move to, on one line."""
    result = settle()

    for expected in CHANGING:
        assert expected.transition is not None
        assert_reported(result.output, expected.workspace, expected.transition.status)


@pytest.mark.usefixtures("stale_estate")
def test_g1_the_dry_run_records_nothing(
    settle: Callable[..., Result],
    recorded: Callable[[str], list[Any]],
) -> None:
    """G1. Without `--commit`, nothing is recorded."""
    before = {workspace: [t.uuid for t in recorded(workspace)] for workspace in WORKSPACES}

    result = settle()

    # The command ran and found the transitions, so "nothing recorded" is not merely the
    # absence of a command.
    assert reported_workspaces(result.output, WORKSPACES) >= {e.workspace for e in CHANGING}, result.output
    assert {workspace: [t.uuid for t in recorded(workspace)] for workspace in WORKSPACES} == before


@pytest.mark.usefixtures("stale_estate")
def test_g1_the_dry_run_does_not_report_a_workspace_whose_status_would_not_change(
    settle: Callable[..., Result],
) -> None:
    """G1. A workspace whose status would not change, whether it has a recorded transition or
    not, is not reported as a transition."""
    result = settle()

    assert reported_workspaces(result.output, WORKSPACES) >= {e.workspace for e in CHANGING}, result.output
    for expected in UNCHANGING:
        assert_not_reported(result.output, expected.workspace)


# G2


@pytest.mark.usefixtures("stale_estate")
@pytest.mark.parametrize("expected", ESTATE, ids=[expected.workspace for expected in ESTATE])
def test_g2_commit_records_the_transition_with_its_previous_status_balance_and_allowance(
    settle: Callable[..., Result],
    recorded: Callable[[str], list[Any]],
    expected: Expected,
) -> None:
    """G2. `--commit` records the transition, from the last recorded status (or `in_credit`
    with none), with the balance and the allowance in force. A workspace whose status does not
    change gets no transition."""
    before = recorded(expected.workspace)

    result = settle("--commit")

    after = recorded(expected.workspace)
    assert [t.uuid for t in after[: len(before)]] == [t.uuid for t in before], result.output

    # The sweep ran and recorded something, so a workspace left alone is not merely the
    # absence of a command.
    assert recorded(TO_IN_ALLOWANCE), result.output

    if expected.transition is None:
        assert len(after) == len(before), result.output
        return

    (added,) = after[len(before) :]
    assert Transition(added.previous_status, added.status) == expected.transition, result.output
    assert added.balance == expected.balance
    assert added.allowance == ALLOWANCE
    assert added.workspace == expected.workspace


@pytest.mark.usefixtures("stale_estate")
def test_g2_commit_records_exactly_the_transitions_the_dry_run_printed(
    settle: Callable[..., Result],
    recorded: Callable[[str], list[Any]],
) -> None:
    """G2. The workspaces `--commit` records a transition for are the ones the dry run named,
    and each new transition's status is the one the dry run named it with."""
    before = {workspace: len(recorded(workspace)) for workspace in WORKSPACES}

    printed = settle().output
    settle("--commit")

    new = {workspace: recorded(workspace)[before[workspace] :] for workspace in WORKSPACES}
    committed = {workspace for workspace, transitions in new.items() if transitions}

    assert committed == {e.workspace for e in CHANGING}
    assert reported_workspaces(printed, WORKSPACES) == committed, printed
    for workspace in committed:
        (transition,) = new[workspace]
        assert_reported(printed, workspace, transition.status)


@pytest.mark.usefixtures("stale_estate")
def test_g2_a_second_commit_records_nothing(
    settle: Callable[..., Result],
    recorded: Callable[[str], list[Any]],
) -> None:
    """G2. A second `--commit` records nothing."""
    before = {workspace: len(recorded(workspace)) for workspace in WORKSPACES}
    settle("--commit")
    after_first = {workspace: [t.uuid for t in recorded(workspace)] for workspace in WORKSPACES}
    assert {w for w in WORKSPACES if len(after_first[w]) > before[w]} == {e.workspace for e in CHANGING}

    result = settle("--commit")

    assert {workspace: [t.uuid for t in recorded(workspace)] for workspace in WORKSPACES} == after_first, result.output


# G3


def known_by_usage_event(session: Session, item: BillingItem, workspace: str) -> None:
    session.add(
        BillingEvent(  # pyright: ignore[reportCallIssue]
            event_start=USAGE_AT,
            event_end=USAGE_AT + timedelta(hours=1),
            item_id=item.uuid,
            workspace=workspace,
            quantity=1.0,
        )
    )


def known_by_rate_sample(session: Session, item: BillingItem, workspace: str) -> None:
    session.add(
        BillableResourceConsumptionRateSample(  # pyright: ignore[reportCallIssue]
            sample_time=USAGE_AT, item_id=item.uuid, workspace=workspace, rate=1.0
        )
    )


def known_by_account_mapping(session: Session, item: BillingItem, workspace: str) -> None:
    WorkspaceAccount.record_mapping(session, uuid4(), workspace)


def known_by_ledger_row(session: Session, item: BillingItem, workspace: str) -> None:
    CreditLedgerTransaction.record_grant(session, workspace=workspace, credits=Decimal(10), reason=REASON)


def known_by_category(session: Session, item: BillingItem, workspace: str) -> None:
    WorkspaceCategory.assign(session, workspace, CATEGORY)


ROUTES = [
    pytest.param(known_by_usage_event, Decimal(0), id="usage-event"),
    pytest.param(known_by_rate_sample, Decimal(0), id="rate-sample"),
    pytest.param(known_by_account_mapping, Decimal(0), id="account-mapping"),
    pytest.param(known_by_ledger_row, Decimal(10), id="ledger-row"),
    pytest.param(known_by_category, Decimal(0), id="category"),
]


@pytest.mark.parametrize(("make_known", "balance"), ROUTES)
def test_g3_settle_covers_a_workspace_known_only_through_one_route(
    db_session: Session,
    item: BillingItem,
    billing_admin_cli: Callable[..., Result],
    settle: Callable[..., Result],
    recorded: Callable[[str], list[Any]],
    make_known: Callable[[Session, BillingItem, str], None],
    balance: Decimal,
) -> None:
    """G3. `billing-admin settle` covers every workspace that `billing-admin workspaces` lists,
    whichever route made it known.

    The workspace's recorded status is `in_allowance`, recorded directly, while its balance is
    0 or more. See the module docstring.
    """
    workspace = "settle-known-one-way"
    make_known(db_session, item, workspace)
    db_session.add(
        CreditStatusTransition(
            workspace=workspace,
            status=CreditStatus.IN_ALLOWANCE,
            previous_status=CreditStatus.IN_CREDIT,
            balance=Decimal(-40),
            allowance=ALLOWANCE,
        )
    )
    db_session.commit()

    listed = billing_admin_cli("workspaces")
    succeeded(listed)
    assert workspace in listed.output.splitlines(), "the setup should make the workspace known"
    (stale,) = recorded(workspace)

    printed = settle().output
    assert_reported(printed, workspace, IN_CREDIT)
    assert [t.uuid for t in recorded(workspace)] == [stale.uuid], "the dry run records nothing"

    settle("--commit")

    first, added = recorded(workspace)
    assert first.uuid == stale.uuid
    assert Transition(added.previous_status, added.status) == (IN_ALLOWANCE, IN_CREDIT)
    assert added.balance == balance
    assert added.allowance == ALLOWANCE


# The allowance in force


@pytest.mark.parametrize(
    ("override", "debited", "status", "allowance"),
    [
        pytest.param("1000", 500, IN_ALLOWANCE, Decimal(1000), id="override-above-the-default"),
        pytest.param("0", 1, OVERDRAWN, Decimal(0), id="zero-override"),
        pytest.param("unlimited", 5000, IN_ALLOWANCE, None, id="unlimited-override"),
    ],
)
def test_settle_works_out_the_status_under_an_allowance_override(
    billing_admin_cli: Callable[..., Result],
    debit_unsettled: Callable[[str, int], None],
    settle: Callable[..., Result],
    recorded: Callable[[str], list[Any]],
    override: str,
    debited: int,
    status: str,
    allowance: Decimal | None,
) -> None:
    """The sweep reads the workspace's override, not the default. Under the default of 100,
    each of these debits would give the other status. An unlimited override is never overdrawn,
    and its transition carries a null allowance.

    The override is set first, while the balance is 0, so setting it settles nothing.
    """
    workspace = "settle-overridden"
    succeeded(billing_admin_cli("set-allowance", workspace, override, "--reason", REASON))
    debit_unsettled(workspace, debited)
    assert recorded(workspace) == []

    printed = settle().output
    assert_reported(printed, workspace, status)

    settle("--commit")

    (added,) = recorded(workspace)
    assert Transition(added.previous_status, added.status) == (IN_CREDIT, status)
    assert added.balance == Decimal(-debited)
    assert added.allowance == allowance


def test_settle_works_out_the_status_under_a_changed_default(
    billing_admin_cli: Callable[..., Result],
    debit_unsettled: Callable[[str, int], None],
    settle: Callable[..., Result],
    recorded: Callable[[str], list[Any]],
) -> None:
    """The sweep reads the current default, not the seeded 100. With the default lowered to 20,
    a debit of 50 is overdrawn where under 100 it would be in allowance."""
    workspace = "settle-default-follower"
    succeeded(billing_admin_cli("set-allowance", "--default", "20", "--reason", REASON))
    debit_unsettled(workspace, 50)
    assert recorded(workspace) == []

    printed = settle().output
    assert_reported(printed, workspace, OVERDRAWN)

    settle("--commit")

    (added,) = recorded(workspace)
    assert Transition(added.previous_status, added.status) == (IN_CREDIT, OVERDRAWN)
    assert added.balance == Decimal(-50)
    assert added.allowance == Decimal(20)
