"""Acceptance tests for T16 stage 3: credit status transitions.

From docs/plans/credit-status-transitions.md. Stage 3 covers S1-S4, S8, S9, S11-S13, S15, S16,
and the ledger-writer half of S10: an ingested billing event, `billing-admin grant` and
`billing-admin recharge`. Unless a test sets one, every workspace has the default allowance of
100 that the migration seeds (A9).

Stage 4 adds the allowance writes, and with them S5-S7, S14, the allowance half of S10, and S8
under an override. An allowance is changed only through the writers the plan names: over HTTP
as a hub_admin whose token carries a `sub` (A13), or with `billing-admin set-allowance` and
`clear-allowance`. Those tests are at the end of the module.

**How a transition is observed.** Through `credit_status_transitions(session, workspace)` in
`accounting_service.models`, which returns the workspace's recorded transitions oldest first,
each carrying the message contract's fields plus `published_at`. Fields are read by attribute:
the plan does not fix the class of what it returns. Only S13, which is about the command itself,
reads `billing-admin credit-status` output.

The plan's Python entry points are looked up on `accounting_service.models` when a test calls
them, not imported at the top, so that until they exist the tests fail one by one rather than
breaking collection of the module.

**How a balance is moved.** Only through the writers the plan names. A debit is a billing event
consumed by the ingester, or an uncharged event charged by `billing-admin recharge`. A credit is
`billing-admin grant`. The pricing policy rates the test SKU at 1 credit per unit with a
multiplier of 1, so an event of quantity N debits exactly N credits.

The CLI is driven through its real argument parsing with CliRunner. The `cli` group opens its
session on `db.get_engine()`, which is pointed at the test's connection, so what it writes is
rolled back with the test. The ingester is given `db_session_factory` for the same reason.

S12 needs two transactions that really commit, which the per-test rollback cannot express. It
runs on a database of its own, migrated once for this module and dropped afterwards, so it
leaves nothing behind and needs no table names to clean up.
"""

import contextlib
import io
import os
import re
import subprocess
import sys
import threading
from collections.abc import Callable, Iterable, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from itertools import pairwise
from pathlib import Path
from typing import Any, NamedTuple
from uuid import uuid4

import pytest
from click.testing import CliRunner, Result
from eodhp_utils.pulsar import messages
from fastapi.testclient import TestClient
from sqlalchemy import Connection, Engine, create_engine, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session, sessionmaker
from testcontainers.community.postgres import PostgresContainer

from accounting_service import db, models
from accounting_service.ingester.messager import AccountingIngesterMessager
from accounting_service.models import BillingEvent, BillingItem, CreditLedgerTransaction
from dev import billing_admin
from tests.conftest import TOKEN_HUB_ADMIN_WITH_SUB
from tests.integration.conftest import bemsg_to_pulsar_msg

REPO_ROOT = Path(__file__).resolve().parents[2]

IN_CREDIT = "in_credit"
IN_ALLOWANCE = "in_allowance"
OVERDRAWN = "overdrawn"

# The default allowance at release, seeded by the migration (A9). No override exists in stage 3.
ALLOWANCE = 100

SKU = "credit-status-test-sku"
POLICY_FROM = datetime(2025, 1, 1, tzinfo=UTC)
USAGE_AT = POLICY_FROM + timedelta(days=30)

# One credit per unit and a multiplier of 1, so an event of quantity N debits N credits.
CONFIG = f"""---
items:
  - sku: "{SKU}"
    name: "Credit status test item"
    unit: "s"
pricing_policy:
  valid_from: "{POLICY_FROM.isoformat()}"
  default_category: standard
  reason: "credit status tests"
  rates:
    - sku: {SKU}
      credits_per_unit: 1
  category_multipliers:
    - category: standard
      multiplier: 1
"""


class Transition(NamedTuple):
    previous_status: str
    status: str


# The plan's Python entry points, looked up when called. See the module docstring.


def credit_status_transitions(session: Session, workspace: str) -> Sequence[Any]:
    """`credit_status_transitions(session, workspace)`: the recorded transitions, oldest first."""
    return list(models.credit_status_transitions(session, workspace))


def settle_credit_status(session: Session, workspaces: Iterable[str]) -> None:
    """`settle_credit_status(session, workspaces)`: records any transitions. Does not commit."""
    models.settle_credit_status(session, workspaces)


def as_transitions(recorded: Sequence[Any]) -> list[Transition]:
    return [Transition(record.previous_status, record.status) for record in recorded]


# Fixtures and writers


def load_policy(session: Session) -> None:
    db.insert_configuration(session, io.StringIO(CONFIG))
    session.commit()


@pytest.fixture
def rated(db_session: Session) -> None:
    """A pricing policy in force since January 2025, rating the test SKU at 1 credit per unit."""
    load_policy(db_session)


@pytest.fixture
def recorded(db_session_factory: sessionmaker[Session]) -> Callable[[str], list[Any]]:
    """The workspace's recorded transitions, oldest first, read in a fresh session."""

    def _recorded(workspace: str) -> list[Any]:
        with db_session_factory() as session:
            return list(credit_status_transitions(session, workspace))

    return _recorded


@pytest.fixture
def recorded_statuses(recorded: Callable[[str], list[Any]]) -> Callable[[str], list[Transition]]:
    """The workspace's recorded transitions, oldest first, as (previous_status, status)."""
    return lambda workspace: as_transitions(recorded(workspace))


def cli_runner_on(engine: Engine | Connection, monkeypatch: pytest.MonkeyPatch) -> Callable[..., Result]:
    """Run `billing-admin ARGS...` with its session bound to `engine`.

    COLUMNS is widened so that Rich, if the command uses it, does not wrap or truncate a cell
    across lines of its table.
    """
    monkeypatch.setattr(db, "get_engine", lambda: engine)
    monkeypatch.setenv("COLUMNS", "250")
    runner = CliRunner()

    def _run(*args: str) -> Result:
        return runner.invoke(billing_admin.cli, list(args), catch_exceptions=False)

    return _run


@pytest.fixture
def billing_admin_cli(db_connection: Connection, monkeypatch: pytest.MonkeyPatch) -> Callable[..., Result]:
    """`billing-admin` inside the test's transaction.

    A session bound to a connection already in a transaction does not commit that transaction,
    so whatever the command writes is rolled back with the test.
    """
    return cli_runner_on(db_connection, monkeypatch)


def a_usage_message(workspace: str, credits: int) -> messages.BillingEvent:
    message: messages.BillingEvent = messages.BillingEvent.get_fake()
    message.uuid = str(uuid4())
    message.sku = SKU
    message.workspace = workspace
    message.quantity = float(credits)
    message.event_start = USAGE_AT.isoformat()
    message.event_end = (USAGE_AT + timedelta(hours=1)).isoformat()

    return message


def consume(factory: sessionmaker[Session], message: messages.BillingEvent) -> Any:  # noqa: ANN401 - eodhp_utils' failure type
    return AccountingIngesterMessager(session_factory=factory).consume(bemsg_to_pulsar_msg(message))


@pytest.fixture
def ingest(rated: None, db_session_factory: sessionmaker[Session]) -> Callable[[str, int], None]:
    """Debit `credits` from a workspace by the ingester consuming one billing event."""

    def _ingest(workspace: str, credits: int) -> None:
        failures = consume(db_session_factory, a_usage_message(workspace, credits))
        assert not failures.any_permanent()
        assert not failures.any_temporary()

    return _ingest


def grant_with(cli: Callable[..., Result], workspace: str, credits: int) -> None:
    result = cli("grant", "--workspace", workspace, "--amount", str(credits), "--reason", "credit status test")
    assert result.exit_code == 0, result.output


@pytest.fixture
def grant(billing_admin_cli: Callable[..., Result]) -> Callable[[str, int], None]:
    """Credit a workspace with `billing-admin grant`."""
    return lambda workspace, credits: grant_with(billing_admin_cli, workspace, credits)


@pytest.fixture
def uncharged_event(rated: None, db_session: Session) -> Callable[[str, int], None]:
    """Record a billing event that carries no debit, for `billing-admin recharge` to charge.

    What the ingester leaves behind when it consumes an event with no policy loaded.
    """

    def _uncharged_event(workspace: str, credits: int) -> None:
        item = BillingItem.find_billing_item(db_session, SKU)
        assert item is not None
        db_session.add(
            BillingEvent(  # pyright: ignore[reportCallIssue]
                event_start=USAGE_AT,
                event_end=USAGE_AT + timedelta(hours=1),
                item_id=item.uuid,
                user=None,
                workspace=workspace,
                quantity=float(credits),
            )
        )
        db_session.commit()

    return _uncharged_event


@pytest.fixture
def recharge(billing_admin_cli: Callable[..., Result]) -> Callable[..., None]:
    """Run `billing-admin recharge --commit`, with any further arguments."""

    def _recharge(*args: str) -> None:
        result = billing_admin_cli("recharge", "--commit", *args)
        assert result.exit_code == 0, result.output

    return _recharge


@pytest.fixture
def recharge_debit(
    uncharged_event: Callable[[str, int], None], recharge: Callable[..., None]
) -> Callable[[str, int], None]:
    """Debit `credits` from a workspace by `billing-admin recharge` charging one event."""

    def _recharge_debit(workspace: str, credits: int) -> None:
        uncharged_event(workspace, credits)
        recharge("--workspace", workspace)

    return _recharge_debit


# S1


def test_s1_a_debit_below_zero_records_in_allowance_and_a_debit_past_the_allowance_records_overdrawn(
    ingest: Callable[[str, int], None],
    recorded: Callable[[str], list[Any]],
) -> None:
    """S1. A debit that takes a workspace from in credit to below zero, but not past its
    allowance, records one transition to `in_allowance`. A later debit that takes it past its
    allowance records one transition to `overdrawn`. Each transition carries the balance after
    the debit and the allowance in force."""
    workspace = "s1-workspace"

    ingest(workspace, 40)

    (below_zero,) = recorded(workspace)
    assert (below_zero.previous_status, below_zero.status) == (IN_CREDIT, IN_ALLOWANCE)
    assert below_zero.balance == Decimal(-40)
    assert below_zero.allowance == Decimal(ALLOWANCE)

    ingest(workspace, 70)

    first, past_allowance = recorded(workspace)
    assert first.uuid == below_zero.uuid
    assert (past_allowance.previous_status, past_allowance.status) == (IN_ALLOWANCE, OVERDRAWN)
    assert past_allowance.balance == Decimal(-110)
    assert past_allowance.allowance == Decimal(ALLOWANCE)


# S2


def test_s2_a_balance_of_exactly_zero_is_in_credit_and_one_more_credit_of_debit_is_in_allowance(
    ingest: Callable[[str, int], None],
    grant: Callable[[str, int], None],
    recorded: Callable[[str], list[Any]],
) -> None:
    """S2. A workspace whose balance is exactly 0 is in credit. One more credit of debit makes
    it in allowance."""
    workspace = "s2-zero-workspace"
    grant(workspace, 10)

    ingest(workspace, 10)
    assert recorded(workspace) == [], "a balance of exactly 0 is in credit"

    ingest(workspace, 1)
    (transition,) = recorded(workspace)
    assert (transition.previous_status, transition.status) == (IN_CREDIT, IN_ALLOWANCE)
    assert transition.balance == Decimal(-1)


def test_s2_a_balance_of_exactly_minus_the_allowance_is_in_allowance_and_one_more_credit_of_debit_is_overdrawn(
    ingest: Callable[[str, int], None],
    recorded: Callable[[str], list[Any]],
) -> None:
    """S2. A workspace whose balance is exactly `-allowance` is in allowance. One more credit of
    debit makes it overdrawn."""
    workspace = "s2-allowance-workspace"

    ingest(workspace, ALLOWANCE)
    assert as_transitions(recorded(workspace)) == [(IN_CREDIT, IN_ALLOWANCE)], (
        "a balance of exactly -allowance is in allowance"
    )

    ingest(workspace, 1)
    listed = recorded(workspace)
    assert as_transitions(listed) == [(IN_CREDIT, IN_ALLOWANCE), (IN_ALLOWANCE, OVERDRAWN)]
    assert listed[-1].balance == Decimal(-ALLOWANCE - 1)


# S3


def test_s3_more_debits_in_allowance_record_no_transition(
    ingest: Callable[[str, int], None],
    recorded_statuses: Callable[[str], list[Transition]],
) -> None:
    """S3. More debits that leave the status unchanged record no transition, in allowance."""
    workspace = "s3-in-allowance-workspace"
    ingest(workspace, 10)

    ingest(workspace, 20)
    ingest(workspace, 30)

    assert recorded_statuses(workspace) == [(IN_CREDIT, IN_ALLOWANCE)]


def test_s3_more_debits_while_overdrawn_record_no_transition(
    ingest: Callable[[str, int], None],
    recorded_statuses: Callable[[str], list[Transition]],
) -> None:
    """S3. More debits that leave the status unchanged record no transition, overdrawn."""
    workspace = "s3-overdrawn-workspace"
    ingest(workspace, 50)
    ingest(workspace, 60)

    ingest(workspace, 20)
    ingest(workspace, 30)

    assert recorded_statuses(workspace) == [(IN_CREDIT, IN_ALLOWANCE), (IN_ALLOWANCE, OVERDRAWN)]


# S4


def test_s4_a_grant_bringing_an_overdrawn_workspace_within_its_allowance_records_in_allowance(
    ingest: Callable[[str, int], None],
    grant: Callable[[str, int], None],
    recorded: Callable[[str], list[Any]],
) -> None:
    """S4. A grant that brings an overdrawn workspace back within its allowance, but leaves it
    below zero, records one transition to `in_allowance`."""
    workspace = "s4-back-within-workspace"
    ingest(workspace, 150)

    grant(workspace, 100)

    listed = recorded(workspace)
    assert as_transitions(listed) == [(IN_CREDIT, OVERDRAWN), (OVERDRAWN, IN_ALLOWANCE)]
    assert listed[-1].balance == Decimal(-50)


@pytest.mark.parametrize(
    ("debited", "granted", "before"),
    [
        pytest.param(50, 50, Transition(IN_CREDIT, IN_ALLOWANCE), id="in-allowance-to-exactly-zero"),
        pytest.param(50, 80, Transition(IN_CREDIT, IN_ALLOWANCE), id="in-allowance-to-above-zero"),
        pytest.param(150, 150, Transition(IN_CREDIT, OVERDRAWN), id="overdrawn-to-exactly-zero"),
        pytest.param(150, 200, Transition(IN_CREDIT, OVERDRAWN), id="overdrawn-to-above-zero"),
    ],
)
def test_s4_a_grant_bringing_a_workspace_to_zero_or_more_records_in_credit(
    ingest: Callable[[str, int], None],
    grant: Callable[[str, int], None],
    recorded: Callable[[str], list[Any]],
    debited: int,
    granted: int,
    before: Transition,
) -> None:
    """S4. A grant that brings an overdrawn or in-allowance workspace to zero or more records one
    transition to `in_credit`."""
    workspace = "s4-to-credit-workspace"
    ingest(workspace, debited)

    grant(workspace, granted)

    listed = recorded(workspace)
    assert as_transitions(listed) == [before, (before.status, IN_CREDIT)]
    assert listed[-1].balance == Decimal(granted - debited)


@pytest.mark.parametrize(
    ("debited", "granted"),
    [
        pytest.param(0, 10, id="in-credit"),
        pytest.param(50, 10, id="in-allowance"),
        pytest.param(200, 50, id="overdrawn"),
    ],
)
def test_s4_a_grant_that_leaves_the_status_unchanged_records_nothing(
    ingest: Callable[[str, int], None],
    grant: Callable[[str, int], None],
    recorded_statuses: Callable[[str], list[Transition]],
    debited: int,
    granted: int,
) -> None:
    """S4. A grant that leaves the status unchanged records nothing."""
    workspace = "s4-unchanged-workspace"
    if debited:
        ingest(workspace, debited)
    before = recorded_statuses(workspace)

    grant(workspace, granted)

    assert recorded_statuses(workspace) == before


# S8


@pytest.mark.parametrize(
    "debited",
    [
        pytest.param(1, id="just-below-zero"),
        pytest.param(60, id="well-within"),
        pytest.param(ALLOWANCE, id="exactly-minus-the-allowance"),
    ],
)
def test_s8_a_negative_balance_within_the_allowance_is_in_allowance_not_overdrawn(
    ingest: Callable[[str, int], None],
    recorded: Callable[[str], list[Any]],
    debited: int,
) -> None:
    """S8. A negative balance within the allowance is in allowance, not overdrawn."""
    workspace = "s8-within-workspace"

    ingest(workspace, debited)

    (transition,) = recorded(workspace)
    assert (transition.previous_status, transition.status) == (IN_CREDIT, IN_ALLOWANCE)
    assert transition.balance == Decimal(-debited)


@pytest.mark.parametrize(
    ("granted", "debited"),
    [
        pytest.param(10, 10, id="zero"),
        pytest.param(10, 3, id="positive"),
    ],
)
def test_s8_a_balance_of_zero_or_more_is_in_credit_under_the_default(
    ingest: Callable[[str, int], None],
    grant: Callable[[str, int], None],
    recorded: Callable[[str], list[Any]],
    granted: int,
    debited: int,
) -> None:
    """S8. A balance of zero or more is in credit. With the default allowance of 100."""
    workspace = "s8-in-credit-workspace"
    grant(workspace, granted)

    ingest(workspace, debited)

    assert recorded(workspace) == []


@pytest.mark.parametrize(
    ("override", "granted", "debited", "expected"),
    [
        pytest.param("0", 10, 10, [], id="zero-allowance-balance-zero"),
        pytest.param("0", 0, 1, [(IN_CREDIT, OVERDRAWN)], id="zero-allowance-balance-negative"),
        pytest.param("1000", 10, 10, [], id="large-allowance-balance-zero"),
        pytest.param("1000", 0, 500, [(IN_CREDIT, IN_ALLOWANCE)], id="large-allowance-balance-past-the-default"),
    ],
)
def test_s8_status_under_an_override(
    client: TestClient,
    authenticate_as: Callable[[dict[str, Any]], None],
    ingest: Callable[[str, int], None],
    grant: Callable[[str, int], None],
    recorded_statuses: Callable[[str], list[Transition]],
    override: str,
    granted: int,
    debited: int,
    expected: list[Transition],
) -> None:
    """S8. A negative balance within the allowance is in allowance, not overdrawn. A balance of
    zero or more is in credit, whatever the allowance.

    The override is set through `PUT /workspaces/{workspace}/accounting/allowance`, as a
    hub_admin whose token has a `sub` (A13). A zero allowance also checks the Behaviour rule that
    such a workspace is never in allowance.
    """
    workspace = "s8-override-workspace"
    authenticate_as(TOKEN_HUB_ADMIN_WITH_SUB)
    response = client.put(
        f"/workspaces/{workspace}/accounting/allowance",
        json={"allowance": override, "reason": "s8"},
        headers={"Authorization": "Bearer your_mock_jwt_token_here"},
    )
    assert response.status_code < 300, response.text
    if granted:
        grant(workspace, granted)

    ingest(workspace, debited)

    assert recorded_statuses(workspace) == expected


# S9


class FailingCommitSession(Session):
    """A session whose commit fails as if the database had gone away."""

    def commit(self) -> None:
        raise OperationalError("COMMIT", None, Exception("injected by the test"))


def test_s9_an_ingested_debit_whose_transaction_rolls_back_records_no_transition(
    rated: None,
    db_connection: Connection,
    ingest: Callable[[str, int], None],
    recorded_statuses: Callable[[str], list[Transition]],
) -> None:
    """S9. If the transaction that wrote a debit rolls back, no transition is recorded.

    The ingester writes a debit that would take the workspace below zero, and its commit fails.
    Then a debit that commits must record the crossing from `in_credit`: had the rolled-back
    transition survived, the status would already be `in_allowance` and nothing new would be
    recorded.
    """
    workspace = "s9-debit-workspace"
    failing = sessionmaker(bind=db_connection, join_transaction_mode="create_savepoint", class_=FailingCommitSession)

    failures = consume(failing, a_usage_message(workspace, 10))

    assert failures.any_temporary(), "the injected commit failure did not reach the ingester"
    assert recorded_statuses(workspace) == []

    ingest(workspace, 10)

    assert recorded_statuses(workspace) == [(IN_CREDIT, IN_ALLOWANCE)]


def test_s9_a_grant_whose_transaction_rolls_back_records_no_transition(
    db_session_factory: sessionmaker[Session],
    ingest: Callable[[str, int], None],
    recorded_statuses: Callable[[str], list[Transition]],
) -> None:
    """S9. If the transaction that wrote a grant rolls back, no transition is recorded.

    Through `settle_credit_status`, the call every writer makes before it commits (ADR 0003),
    because no grant writer offers a way to roll back after settling. The same grant settled and
    committed then records the transition, so the first half is not passing vacuously.
    """
    workspace = "s9-grant-workspace"
    ingest(workspace, 50)

    with db_session_factory() as session:
        CreditLedgerTransaction.record_grant(session, workspace=workspace, credits=Decimal(60), reason="s9")
        settle_credit_status(session, [workspace])
        session.rollback()

    assert recorded_statuses(workspace) == [(IN_CREDIT, IN_ALLOWANCE)]

    with db_session_factory() as session:
        CreditLedgerTransaction.record_grant(session, workspace=workspace, credits=Decimal(60), reason="s9")
        settle_credit_status(session, [workspace])
        session.commit()

    assert recorded_statuses(workspace) == [(IN_CREDIT, IN_ALLOWANCE), (IN_ALLOWANCE, IN_CREDIT)]


# S10, the ledger writers


@pytest.mark.parametrize(
    ("writer", "already_debited", "credits", "expected"),
    [
        pytest.param("ingester", 0, 10, (IN_CREDIT, IN_ALLOWANCE), id="ingested-event-across-zero"),
        pytest.param("ingester", 50, 60, (IN_ALLOWANCE, OVERDRAWN), id="ingested-event-across-the-allowance"),
        pytest.param("recharge", 0, 10, (IN_CREDIT, IN_ALLOWANCE), id="recharge-across-zero"),
        pytest.param("recharge", 50, 60, (IN_ALLOWANCE, OVERDRAWN), id="recharge-across-the-allowance"),
        pytest.param("grant", 50, 60, (IN_ALLOWANCE, IN_CREDIT), id="grant-across-zero"),
        pytest.param("grant", 150, 100, (OVERDRAWN, IN_ALLOWANCE), id="grant-across-the-allowance"),
    ],
)
def test_s10_every_ledger_writer_settles(
    ingest: Callable[[str, int], None],
    recharge_debit: Callable[[str, int], None],
    grant: Callable[[str, int], None],
    recorded_statuses: Callable[[str], list[Transition]],
    writer: str,
    already_debited: int,
    credits: int,
    expected: Transition,
) -> None:
    """S10, the ledger-writer half. Each of these, taking a workspace across zero or across its
    allowance, records a transition: an ingested billing event, `billing-admin grant`,
    `billing-admin recharge`.

    The guard ADR 0003 relies on: a new ledger writer adds a case here.
    """
    writers = {"ingester": ingest, "recharge": recharge_debit, "grant": grant}
    workspace = f"s10-{writer}-workspace"
    if already_debited:
        ingest(workspace, already_debited)
    before = recorded_statuses(workspace)

    writers[writer](workspace, credits)

    assert recorded_statuses(workspace) == [*before, expected]


# S11


@pytest.mark.parametrize(
    ("batch_args", "across_both_expected"),
    [
        pytest.param((), [(IN_CREDIT, OVERDRAWN)], id="one-batch"),
        pytest.param(
            ("--batch", "1"),
            [(IN_CREDIT, IN_ALLOWANCE), (IN_ALLOWANCE, OVERDRAWN)],
            id="a-batch-per-event",
        ),
    ],
)
def test_s11_recharge_records_at_most_one_transition_per_workspace_per_committed_batch(
    ingest: Callable[[str, int], None],
    grant: Callable[[str, int], None],
    uncharged_event: Callable[[str, int], None],
    recharge: Callable[..., None],
    recorded: Callable[[str], list[Any]],
    batch_args: tuple[str, ...],
    across_both_expected: list[Transition],
) -> None:
    """S11. `billing-admin recharge` records at most one transition per workspace per committed
    batch, even when the batch holds many debits for that workspace. The transition goes from the
    status before the batch to the status after it, even if the batch crossed more than one line.
    A run of several batches can record several transitions for one workspace, one per batch at
    most.

    Three workspaces in one run: one crosses both lines, one starts in allowance and crosses the
    allowance, one starts in credit and only crosses zero. In one batch, the first records one
    transition from `in_credit` to `overdrawn`. With a batch per event, it records one
    transition at the batch that takes it below zero (-30) and one at the batch that takes it
    past the allowance (-120), and none for the batches in between.
    """
    across_both = "s11-across-both-workspace"
    across_allowance = "s11-across-allowance-workspace"
    across_zero = "s11-across-zero-workspace"

    ingest(across_allowance, 50)
    grant(across_zero, 100)
    for _ in range(5):
        uncharged_event(across_both, 30)  # -30, -60, -90, -120, -150
    for _ in range(4):
        uncharged_event(across_allowance, 20)  # -70, -90, -110, -130
    for _ in range(3):
        uncharged_event(across_zero, 40)  # 60, 20, -20

    recharge(*batch_args)

    both = recorded(across_both)
    assert as_transitions(both) == across_both_expected
    assert both[-1].balance == Decimal(-150 if not batch_args else -120)

    allowance = recorded(across_allowance)
    assert as_transitions(allowance) == [(IN_CREDIT, IN_ALLOWANCE), (IN_ALLOWANCE, OVERDRAWN)]
    assert allowance[-1].balance == Decimal(-130 if not batch_args else -110)

    zero = recorded(across_zero)
    assert as_transitions(zero) == [(IN_CREDIT, IN_ALLOWANCE)]
    assert zero[-1].balance == Decimal(-20)


# S12


CONCURRENCY_DATABASE = "credit_status_concurrency"


@pytest.fixture(scope="module")
def committing_engine(postgres_container: PostgresContainer) -> Iterator[Engine]:
    """An engine on a database of its own, migrated to head with a pricing policy loaded.

    For S12, whose transactions must really commit. A second database in the session's container,
    dropped when the module finishes, so whatever the test commits goes with it. alembic runs in
    a subprocess, as in the `db_schema` fixture, with the address pointed at this database.
    """
    host = postgres_container.get_container_host_ip()
    port = str(postgres_container.get_exposed_port(5432))
    user = postgres_container.username
    password = postgres_container.password

    admin = create_engine(
        f"postgresql+psycopg://{user}:{password}@{host}:{port}/{postgres_container.dbname}",
        isolation_level="AUTOCOMMIT",
    )
    with admin.connect() as connection:
        connection.execute(text(f"DROP DATABASE IF EXISTS {CONCURRENCY_DATABASE} WITH (FORCE)"))
        connection.execute(text(f"CREATE DATABASE {CONCURRENCY_DATABASE}"))

    env = dict(os.environ) | {
        "SQL_DRIVER": "postgresql+psycopg",
        "SQL_HOST": host,
        "SQL_PORT": port,
        "SQL_USER": user,
        "SQL_PASSWORD": password,
        "SQL_DATABASE": CONCURRENCY_DATABASE,
        "SQL_SCHEMA": "public",
    }
    result = subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"alembic upgrade head failed:\n{result.stdout}\n{result.stderr}"

    engine = create_engine(f"postgresql+psycopg://{user}:{password}@{host}:{port}/{CONCURRENCY_DATABASE}")
    with Session(engine) as session:
        load_policy(session)

    try:
        yield engine
    finally:
        engine.dispose()
        with admin.connect() as connection:
            connection.execute(text(f"DROP DATABASE IF EXISTS {CONCURRENCY_DATABASE} WITH (FORCE)"))
        admin.dispose()


@pytest.mark.parametrize(
    ("workspace", "starting", "each", "before", "expected", "crossing_balance"),
    [
        pytest.param(
            "s12-neither-alone-workspace",
            10,
            6,
            [],
            (IN_CREDIT, IN_ALLOWANCE),
            -2,
            id="across-zero-neither-alone",
        ),
        pytest.param(
            "s12-each-alone-workspace",
            0,
            5,
            [],
            (IN_CREDIT, IN_ALLOWANCE),
            -5,
            id="across-zero-each-alone",
        ),
        pytest.param(
            "s12-allowance-workspace",
            -95,
            3,
            [(IN_CREDIT, IN_ALLOWANCE)],
            (IN_ALLOWANCE, OVERDRAWN),
            -101,
            id="across-the-allowance-neither-alone",
        ),
    ],
)
def test_s12_two_concurrent_transactions_together_crossing_a_line_record_exactly_one_transition(
    committing_engine: Engine,
    monkeypatch: pytest.MonkeyPatch,
    workspace: str,
    starting: int,
    each: int,
    before: list[Transition],
    expected: Transition,
    crossing_balance: int,
) -> None:
    """S12. Two concurrent transactions on one workspace, which together take it across zero or
    across its allowance, record exactly one transition. PostgreSQL only.

    Two ingester consumers, each on its own connection, each debit the workspace once. Their
    sessions wait for each other just before committing, for up to two seconds, so that without
    serialisation both have written and settled before either commits. That exposes both
    failures ADR 0002 names: when neither debit crosses the line alone, both see no crossing and
    nothing is recorded; when each crosses it alone, both record the same transition. A writer
    that serialises the check holds the other back until it commits, the wait times out, and the
    two run one after the other.

    A consume that fails temporarily is retried, as Pulsar would redeliver it, so a writer that
    serialises by failing and retrying passes as well.

    The transition carries the balance after the debit that caused the crossing (S1), not the
    final balance: `crossing_balance`. When each debit crosses alone, the first to commit
    crosses, at one debit below the start. When neither crosses alone, the second does, at two.
    """

    def read() -> list[Any]:
        with Session(committing_engine) as session:
            return list(credit_status_transitions(session, workspace))

    if starting > 0:
        grant_with(cli_runner_on(committing_engine, monkeypatch), workspace, starting)
    elif starting < 0:
        failures = consume(sessionmaker(bind=committing_engine), a_usage_message(workspace, -starting))
        assert not failures.any_permanent()
        assert not failures.any_temporary()
    assert as_transitions(read()) == before

    meeting = threading.Barrier(2)

    class MeetBeforeCommit(Session):
        def commit(self) -> None:
            with contextlib.suppress(threading.BrokenBarrierError):
                meeting.wait(timeout=2)
            super().commit()

    concurrent = sessionmaker(bind=committing_engine, class_=MeetBeforeCommit)

    def debit_once() -> None:
        message = a_usage_message(workspace, each)
        for _ in range(5):
            failures = consume(concurrent, message)
            assert not failures.any_permanent()
            if not failures.any_temporary():
                return
        pytest.fail("the debit failed temporarily five times")

    with ThreadPoolExecutor(max_workers=2) as pool:
        for outcome in [pool.submit(debit_once), pool.submit(debit_once)]:
            outcome.result(timeout=60)

    with Session(committing_engine) as session:
        assert CreditLedgerTransaction.balance(session, workspace) == starting - 2 * each

    listed = read()
    assert as_transitions(listed) == [*before, expected]
    assert listed[-1].balance == Decimal(crossing_balance)


# S13


STATUS = re.compile(rf"(?<![A-Za-z0-9_])({IN_CREDIT}|{IN_ALLOWANCE}|{OVERDRAWN})(?![A-Za-z0-9_])")


def transition_lines(output: str) -> list[str]:
    """The lines of `billing-admin credit-status` output that show a transition.

    A line naming exactly two statuses is one transition: its previous status and its status.
    A line naming one, such as a summary of the current status, is not. A line naming more
    cannot be read unambiguously and fails the test.
    """
    lines = []
    for line in output.splitlines():
        statuses = STATUS.findall(line)
        assert len(statuses) <= 2, f"cannot read a transition from a line naming {len(statuses)} statuses: {line!r}"
        if len(statuses) == 2:
            lines.append(line)

    return lines


def mentions_amount(line: str, amount: Decimal) -> bool:
    """Whether `line` shows `amount` as a number, with or without trailing decimal zeros.

    Bounded on both sides by anything but a word character, a point, a colon or a hyphen, so
    that digits inside a UUID or a timestamp do not count.
    """
    whole = format(amount.normalize(), "f")
    return re.search(rf"(?<![\w.:-]){re.escape(whole)}(\.0+)?(?![\w.:])", line) is not None


def test_s13_credit_status_lists_every_transition_of_the_workspace_newest_first(
    ingest: Callable[[str, int], None],
    grant: Callable[[str, int], None],
    recorded: Callable[[str], list[Any]],
    billing_admin_cli: Callable[..., Result],
) -> None:
    """S13. `billing-admin credit-status` lists every transition recorded for the workspace,
    newest first, with its previous status, its status, its balance and allowance, and whether
    and when it was published. `credit_status_transitions` returns the same transitions, oldest
    first.

    Another workspace's transitions are not listed. Nothing is published in stage 3, as the relay
    is stage 6, so every row shows `unpublished`. The order of the two statuses within a line is
    not fixed by the plan, so each line is checked to name the pair, not which comes first.
    """
    workspace = "s13-workspace"
    other = "s13-other-workspace"
    ingest(workspace, 10)  # -10
    ingest(workspace, 100)  # -110
    grant(workspace, 200)  # 90
    ingest(other, 500)

    listed = recorded(workspace)
    assert as_transitions(listed) == [
        (IN_CREDIT, IN_ALLOWANCE),
        (IN_ALLOWANCE, OVERDRAWN),
        (OVERDRAWN, IN_CREDIT),
    ]
    assert [record.balance for record in listed] == [Decimal(-10), Decimal(-110), Decimal(90)]
    assert all(record.workspace == workspace for record in listed)
    assert all(record.published_at is None for record in listed)
    assert len({record.uuid for record in listed}) == len(listed)
    assert [record.at for record in listed] == sorted(record.at for record in listed)

    result = billing_admin_cli("credit-status", workspace)

    assert result.exit_code == 0, result.output
    lines = transition_lines(result.output)
    newest_first = list(reversed(listed))
    assert len(lines) == len(newest_first), result.output
    for line, record in zip(lines, newest_first, strict=True):
        assert sorted(STATUS.findall(line)) == sorted([record.previous_status, record.status]), line
        assert mentions_amount(line, record.balance), line
        assert mentions_amount(line, Decimal(ALLOWANCE)), line
        assert "unpublished" in line, line


def test_s13_credit_status_says_a_workspace_with_no_transition_has_none_and_exits_0(
    ingest: Callable[[str, int], None],
    recorded: Callable[[str], list[Any]],
    billing_admin_cli: Callable[..., Result],
) -> None:
    """S13, and the `credit-status` interface: a workspace with no transition prints that it has
    none and exits 0.

    The wording is not fixed by the plan, so only that something is printed and that no
    transition is listed are checked.
    """
    ingest("s13-other-workspace", 500)
    workspace = "s13-quiet-workspace"
    assert recorded(workspace) == []

    result = billing_admin_cli("credit-status", workspace)

    assert result.exit_code == 0, result.output
    assert result.output.strip(), "printed nothing for a workspace with no transition"
    assert transition_lines(result.output) == []


# S15


def test_s15_each_transition_records_the_status_it_left(
    ingest: Callable[[str, int], None],
    grant: Callable[[str, int], None],
    recorded_statuses: Callable[[str], list[Transition]],
) -> None:
    """S15. A transition records the status it left as `previous_status`. A workspace's first
    transition has `previous_status: in_credit`. Each later one has the `status` of the
    transition before it."""
    workspace = "s15-workspace"
    ingest(workspace, 10)  # -10
    ingest(workspace, 100)  # -110
    grant(workspace, 50)  # -60
    grant(workspace, 100)  # 40
    ingest(workspace, 200)  # -160

    listed = recorded_statuses(workspace)

    assert listed == [
        (IN_CREDIT, IN_ALLOWANCE),
        (IN_ALLOWANCE, OVERDRAWN),
        (OVERDRAWN, IN_ALLOWANCE),
        (IN_ALLOWANCE, IN_CREDIT),
        (IN_CREDIT, OVERDRAWN),
    ]
    assert listed[0].previous_status == IN_CREDIT
    for earlier, later in pairwise(listed):
        assert later.previous_status == earlier.status
    assert all(transition.previous_status != transition.status for transition in listed)


# S16


def test_s16_one_debit_past_the_allowance_records_one_transition_from_in_credit_to_overdrawn(
    ingest: Callable[[str, int], None],
    recorded: Callable[[str], list[Any]],
) -> None:
    """S16. One debit that takes an in-credit workspace past its allowance records one
    transition, from `in_credit` to `overdrawn`, and none to `in_allowance`."""
    workspace = "s16-debit-workspace"

    ingest(workspace, ALLOWANCE + 1)

    (transition,) = recorded(workspace)
    assert (transition.previous_status, transition.status) == (IN_CREDIT, OVERDRAWN)
    assert transition.balance == Decimal(-ALLOWANCE - 1)
    assert transition.allowance == Decimal(ALLOWANCE)


@pytest.mark.parametrize("granted", [ALLOWANCE + 1, ALLOWANCE + 50], ids=["to-exactly-zero", "to-above-zero"])
def test_s16_one_grant_from_overdrawn_to_zero_or_more_records_one_transition_to_in_credit(
    ingest: Callable[[str, int], None],
    grant: Callable[[str, int], None],
    recorded: Callable[[str], list[Any]],
    granted: int,
) -> None:
    """S16. One grant that takes an overdrawn workspace to zero or more records one transition,
    from `overdrawn` to `in_credit`."""
    workspace = "s16-grant-workspace"
    ingest(workspace, ALLOWANCE + 1)

    grant(workspace, granted)

    listed = recorded(workspace)
    assert as_transitions(listed) == [(IN_CREDIT, OVERDRAWN), (OVERDRAWN, IN_CREDIT)]
    assert listed[-1].balance == Decimal(granted - ALLOWANCE - 1)


# Stage 4: the allowance writers

AUTH_HEADERS = {"Authorization": "Bearer your_mock_jwt_token_here"}
REASON = "credit status test"

WRITERS = [pytest.param("http", id="over-http"), pytest.param("cli", id="with-the-cli")]


def succeeded(result: Result) -> None:
    assert result.exit_code == 0, result.output


def assert_written(response: Any) -> None:  # noqa: ANN401 - starlette returns httpx2's or httpx's Response
    """A write succeeded. The plan fixes what a write returns, not its 2xx code."""
    assert 200 <= response.status_code < 300, f"{response.status_code}: {response.text}"


@pytest.fixture
def hub_admin_api(client: TestClient, authenticate_as: Callable[[dict[str, Any]], None]) -> TestClient:
    """The API as a hub_admin whose token has a `sub`, which an allowance write records (A13)."""
    authenticate_as(TOKEN_HUB_ADMIN_WITH_SUB)
    return client


@pytest.fixture
def set_override(
    hub_admin_api: TestClient, billing_admin_cli: Callable[..., Result]
) -> Callable[[str, str, str | None], None]:
    """Set a workspace's override over `http` or with the `cli`. An amount of `None` is unlimited."""

    def _set_override(via: str, workspace: str, amount: str | None) -> None:
        if via == "http":
            assert_written(
                hub_admin_api.put(
                    f"/workspaces/{workspace}/accounting/allowance",
                    json={"allowance": amount, "reason": REASON},
                    headers=AUTH_HEADERS,
                )
            )
        else:
            given = "unlimited" if amount is None else amount
            succeeded(billing_admin_cli("set-allowance", workspace, given, "--reason", REASON))

    return _set_override


@pytest.fixture
def clear_override(hub_admin_api: TestClient, billing_admin_cli: Callable[..., Result]) -> Callable[[str, str], None]:
    """Remove a workspace's override over `http` or with the `cli`."""

    def _clear_override(via: str, workspace: str) -> None:
        if via == "http":
            assert_written(
                hub_admin_api.delete(
                    f"/workspaces/{workspace}/accounting/allowance", params={"reason": REASON}, headers=AUTH_HEADERS
                )
            )
        else:
            succeeded(billing_admin_cli("clear-allowance", workspace, "--reason", REASON))

    return _clear_override


@pytest.fixture
def set_default(hub_admin_api: TestClient, billing_admin_cli: Callable[..., Result]) -> Callable[[str, str], None]:
    """Change the default allowance over `http` or with the `cli`."""

    def _set_default(via: str, amount: str) -> None:
        if via == "http":
            assert_written(
                hub_admin_api.put(
                    "/accounting/allowance/default", json={"allowance": amount, "reason": REASON}, headers=AUTH_HEADERS
                )
            )
        else:
            succeeded(billing_admin_cli("set-allowance", "--default", amount, "--reason", REASON))

    return _set_default


# S5


@pytest.mark.parametrize("via", WRITERS)
def test_s5_raising_an_overdrawn_workspaces_override_to_cover_it_records_in_allowance(
    ingest: Callable[[str, int], None],
    set_override: Callable[[str, str, str | None], None],
    recorded: Callable[[str], list[Any]],
    via: str,
) -> None:
    """S5. Raising an overdrawn workspace's override until it is within the allowance records a
    transition to `in_allowance`. The transition carries the balance and the new allowance."""
    workspace = "s5-raised-workspace"
    ingest(workspace, 150)

    set_override(via, workspace, "200")

    listed = recorded(workspace)
    assert as_transitions(listed) == [(IN_CREDIT, OVERDRAWN), (OVERDRAWN, IN_ALLOWANCE)]
    assert listed[-1].balance == Decimal(-150)
    assert listed[-1].allowance == Decimal(200)


@pytest.mark.parametrize("via", WRITERS)
def test_s5_lowering_an_in_allowance_workspaces_override_past_it_records_overdrawn(
    ingest: Callable[[str, int], None],
    set_override: Callable[[str, str, str | None], None],
    recorded: Callable[[str], list[Any]],
    via: str,
) -> None:
    """S5. Lowering an in-allowance workspace's override until it is past the allowance records a
    transition to `overdrawn`. The transition carries the balance and the new allowance."""
    workspace = "s5-lowered-workspace"
    ingest(workspace, 50)

    set_override(via, workspace, "20")

    listed = recorded(workspace)
    assert as_transitions(listed) == [(IN_CREDIT, IN_ALLOWANCE), (IN_ALLOWANCE, OVERDRAWN)]
    assert listed[-1].balance == Decimal(-50)
    assert listed[-1].allowance == Decimal(20)


@pytest.mark.parametrize(
    ("granted", "debited", "override", "expected"),
    [
        pytest.param(10, 0, "0", [], id="in-credit-to-a-zero-allowance"),
        pytest.param(10, 10, "0", [], id="balance-zero-to-a-zero-allowance"),
        pytest.param(10, 0, None, [], id="in-credit-to-unlimited"),
        pytest.param(0, 50, "1000", [(IN_CREDIT, IN_ALLOWANCE)], id="in-allowance-raised"),
        pytest.param(0, 50, "50", [(IN_CREDIT, IN_ALLOWANCE)], id="in-allowance-lowered-to-exactly-the-balance"),
        pytest.param(0, 50, None, [(IN_CREDIT, IN_ALLOWANCE)], id="in-allowance-to-unlimited"),
        pytest.param(
            0,
            150,
            "1000000",
            [(IN_CREDIT, OVERDRAWN), (OVERDRAWN, IN_ALLOWANCE)],
            id="overdrawn-raised-far-past-the-balance",
        ),
    ],
)
def test_s5_an_allowance_change_never_moves_a_workspace_to_or_from_in_credit(
    ingest: Callable[[str, int], None],
    grant: Callable[[str, int], None],
    set_override: Callable[[str, str, str | None], None],
    recorded_statuses: Callable[[str], list[Transition]],
    granted: int,
    debited: int,
    override: str | None,
    expected: list[Transition],
) -> None:
    """S5. An allowance change never moves a workspace to or from `in_credit`, because
    `in_credit` depends on the balance alone. A raised allowance takes an overdrawn workspace to
    `in_allowance` and no further, however far it is raised."""
    workspace = "s5-in-credit-workspace"
    if granted:
        grant(workspace, granted)
    if debited:
        ingest(workspace, debited)

    set_override("http", workspace, override)

    assert recorded_statuses(workspace) == expected


# S6


@pytest.mark.parametrize("via", WRITERS)
@pytest.mark.parametrize(
    ("debited", "override", "on_removal"),
    [
        pytest.param(150, "200", Transition(IN_ALLOWANCE, OVERDRAWN), id="override-covered-it-the-default-does-not"),
        pytest.param(150, None, Transition(IN_ALLOWANCE, OVERDRAWN), id="unlimited-covered-it-the-default-does-not"),
        pytest.param(50, "20", Transition(OVERDRAWN, IN_ALLOWANCE), id="override-did-not-cover-it-the-default-does"),
        pytest.param(50, "200", None, id="same-status-under-the-default"),
    ],
)
def test_s6_removing_an_override_records_a_transition_if_the_default_gives_a_different_status(
    ingest: Callable[[str, int], None],
    set_override: Callable[[str, str, str | None], None],
    clear_override: Callable[[str, str], None],
    recorded: Callable[[str], list[Any]],
    debited: int,
    override: str | None,
    on_removal: Transition | None,
    via: str,
) -> None:
    """S6. Removing an override records a transition if the default gives a different status,
    and none if it gives the same. The transition carries the default as its allowance."""
    workspace = "s6-workspace"
    ingest(workspace, debited)
    set_override("http", workspace, override)
    before = recorded(workspace)

    clear_override(via, workspace)

    listed = recorded(workspace)
    if on_removal is None:
        assert as_transitions(listed) == as_transitions(before)
    else:
        assert as_transitions(listed) == [*as_transitions(before), on_removal]
        assert listed[-1].balance == Decimal(-debited)
        assert listed[-1].allowance == Decimal(ALLOWANCE)


# S7


@pytest.mark.parametrize("via", WRITERS)
def test_s7_a_change_to_the_default_settles_every_listed_workspace_without_an_override(
    ingest: Callable[[str, int], None],
    grant: Callable[[str, int], None],
    set_override: Callable[[str, str, str | None], None],
    set_default: Callable[[str, str], None],
    recorded: Callable[[str], list[Any]],
    billing_admin_cli: Callable[..., Result],
    via: str,
) -> None:
    """S7. A change to the default records a transition for every workspace without an override
    whose status changes, and none for workspaces with an override.

    "Every workspace" is the set `billing-admin workspaces` lists (stage 4), so each workspace
    here is checked to be on that list first. Each overridden workspace would change status at
    one of the two changes if it followed the default. The transitions carry the new default.
    """
    follows = "s7-follows-workspace"
    overdrawn = "s7-overdrawn-workspace"
    in_credit = "s7-in-credit-workspace"
    overridden_in_allowance = "s7-overridden-in-allowance-workspace"
    overridden_overdrawn = "s7-overridden-overdrawn-workspace"
    unlimited = "s7-unlimited-workspace"

    ingest(follows, 50)  # in allowance under 100, overdrawn under 40, in allowance under 200
    ingest(overdrawn, 150)  # overdrawn under 100 and 40, in allowance under 200
    grant(in_credit, 10)
    ingest(overridden_in_allowance, 50)
    set_override("http", overridden_in_allowance, "100")
    ingest(overridden_overdrawn, 150)
    set_override("http", overridden_overdrawn, "100")
    ingest(unlimited, 150)
    set_override("http", unlimited, None)

    every = [follows, overdrawn, in_credit, overridden_in_allowance, overridden_overdrawn, unlimited]
    listing = billing_admin_cli("workspaces")
    succeeded(listing)
    assert set(every) <= set(listing.output.split()), listing.output
    before = {workspace: as_transitions(recorded(workspace)) for workspace in every}

    set_default(via, "40")

    after_lowering = {workspace: recorded(workspace) for workspace in every}
    assert as_transitions(after_lowering[follows]) == [*before[follows], (IN_ALLOWANCE, OVERDRAWN)]
    assert after_lowering[follows][-1].balance == Decimal(-50)
    assert after_lowering[follows][-1].allowance == Decimal(40)
    for workspace in every:
        if workspace != follows:
            assert as_transitions(after_lowering[workspace]) == before[workspace], workspace

    set_default(via, "200")

    after_raising = {workspace: recorded(workspace) for workspace in every}
    assert as_transitions(after_raising[follows]) == [
        *before[follows],
        (IN_ALLOWANCE, OVERDRAWN),
        (OVERDRAWN, IN_ALLOWANCE),
    ]
    assert after_raising[follows][-1].allowance == Decimal(200)
    assert as_transitions(after_raising[overdrawn]) == [*before[overdrawn], (OVERDRAWN, IN_ALLOWANCE)]
    assert after_raising[overdrawn][-1].balance == Decimal(-150)
    assert after_raising[overdrawn][-1].allowance == Decimal(200)
    for workspace in [in_credit, overridden_in_allowance, overridden_overdrawn, unlimited]:
        assert as_transitions(after_raising[workspace]) == before[workspace], workspace


# S14


@pytest.mark.parametrize("via", WRITERS)
def test_s14_a_workspace_with_an_unlimited_override_is_never_overdrawn(
    ingest: Callable[[str, int], None],
    set_override: Callable[[str, str, str | None], None],
    recorded: Callable[[str], list[Any]],
    via: str,
) -> None:
    """S14. A workspace with an unlimited override records no transition to `overdrawn`, whatever
    its balance. Below zero it is in allowance, and the transition carries `allowance: null`."""
    workspace = "s14-unlimited-workspace"
    set_override(via, workspace, None)

    ingest(workspace, 1000)
    ingest(workspace, 100000)

    (transition,) = recorded(workspace)
    assert (transition.previous_status, transition.status) == (IN_CREDIT, IN_ALLOWANCE)
    assert transition.balance == Decimal(-1000)
    assert transition.allowance is None


@pytest.mark.parametrize("via", WRITERS)
def test_s14_setting_an_overdrawn_workspaces_override_to_unlimited_records_in_allowance_with_null(
    ingest: Callable[[str, int], None],
    set_override: Callable[[str, str, str | None], None],
    recorded: Callable[[str], list[Any]],
    via: str,
) -> None:
    """S14. Setting an overdrawn workspace's override to unlimited records a transition to
    `in_allowance` with `allowance: null`."""
    workspace = "s14-overdrawn-workspace"
    ingest(workspace, 150)

    set_override(via, workspace, None)

    listed = recorded(workspace)
    assert as_transitions(listed) == [(IN_CREDIT, OVERDRAWN), (OVERDRAWN, IN_ALLOWANCE)]
    assert listed[-1].balance == Decimal(-150)
    assert listed[-1].allowance is None


# S10, the allowance writers


@pytest.mark.parametrize("via", WRITERS)
@pytest.mark.parametrize("write", ["set-override", "remove-override", "set-default"])
def test_s10_every_allowance_writer_settles(
    ingest: Callable[[str, int], None],
    set_override: Callable[[str, str, str | None], None],
    clear_override: Callable[[str, str], None],
    set_default: Callable[[str, str], None],
    recorded_statuses: Callable[[str], list[Transition]],
    write: str,
    via: str,
) -> None:
    """S10, the allowance half. The allowance endpoints and the allowance commands, taking a
    workspace across its allowance, each record a transition. They can only cross the allowance
    (S5).

    The guard ADR 0003 relies on: a new allowance writer adds a case here. The workspace starts
    overdrawn under the default of 100. Setting an override or the default to 200 brings it
    within; removing an override of 200 takes it past the default again.
    """
    workspace = f"s10-{write}-{via}-workspace"
    ingest(workspace, 150)
    if write == "remove-override":
        set_override(via, workspace, "200")
    before = recorded_statuses(workspace)

    if write == "set-override":
        set_override(via, workspace, "200")
        expected = Transition(OVERDRAWN, IN_ALLOWANCE)
    elif write == "remove-override":
        clear_override(via, workspace)
        expected = Transition(IN_ALLOWANCE, OVERDRAWN)
    else:
        set_default(via, "200")
        expected = Transition(OVERDRAWN, IN_ALLOWANCE)

    assert recorded_statuses(workspace) == [*before, expected]
