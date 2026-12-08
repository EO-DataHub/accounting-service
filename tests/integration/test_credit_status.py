"""Acceptance tests for T16 stage 3: credit status transitions.

From docs/plans/credit-status-transitions.md. Stage 3 covers S1-S4, S8, S9, S11-S13, S15, S16,
and the ledger-writer half of S10: an ingested billing event, `billing-admin grant` and
`billing-admin recharge`. The allowance writes are stage 4, so every workspace here has the
default allowance of 100 that the migration seeds (A9), and a test that needs an override is
skipped until then.

**How a transition is observed.** The plan names one read for recorded transitions,
`billing-admin credit-status WORKSPACE`, which prints them newest first with `previous_status`,
`status` and `published_at`. It names no table, no model and no Python read, so these tests read
transitions only through that command. `transitions()` takes every output line that names
exactly two statuses as one transition, and reads the first as `previous_status` and the second
as `status`, the order the plan lists them in. Lines naming one status, such as a summary of the
current status, are ignored. A line naming more than two fails the test, because it cannot be
read unambiguously. Statuses are matched as the contract spells them: `in_credit`,
`in_allowance`, `overdrawn`.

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
import importlib
import io
import os
import re
import subprocess
import sys
import threading
from collections.abc import Callable, Iterable, Iterator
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

from accounting_service import db
from accounting_service.ingester.messager import AccountingIngesterMessager
from accounting_service.models import BillingEvent, BillingItem, CreditLedgerTransaction
from dev import billing_admin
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

STATUS = re.compile(rf"(?<![A-Za-z0-9_])({IN_CREDIT}|{IN_ALLOWANCE}|{OVERDRAWN})(?![A-Za-z0-9_])")


class Transition(NamedTuple):
    previous_status: str
    status: str


def transitions(output: str) -> list[Transition]:
    """The transitions `billing-admin credit-status` printed, in the order it printed them.

    See the module docstring for how a line is read.
    """
    found: list[Transition] = []
    for line in output.splitlines():
        statuses = STATUS.findall(line)
        assert len(statuses) <= 2, f"cannot read a transition from a line naming {len(statuses)} statuses: {line!r}"
        if len(statuses) == 2:
            found.append(Transition(*statuses))

    return found


def settle_credit_status(session: Session, workspaces: Iterable[str]) -> None:
    """The plan's `settle_credit_status(session, workspaces)`.

    The plan does not name its module. This assumes `accounting_service.credit_status`, and
    imports it when called, so that until it exists only the tests that call it fail and the
    rest of the suite still collects.
    """
    module = importlib.import_module("accounting_service.credit_status")
    module.settle_credit_status(session, workspaces)


# Fixtures and writers


def load_policy(session: Session) -> None:
    db.insert_configuration(session, io.StringIO(CONFIG))
    session.commit()


@pytest.fixture
def rated(db_session: Session) -> None:
    """A pricing policy in force since January 2025, rating the test SKU at 1 credit per unit."""
    load_policy(db_session)


def cli_runner_on(engine: Engine | Connection, monkeypatch: pytest.MonkeyPatch) -> Callable[..., Result]:
    """Run `billing-admin ARGS...` with its session bound to `engine`.

    COLUMNS is widened so that Rich, if the command uses it, does not wrap or truncate a status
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


def read_credit_status(cli: Callable[..., Result], workspace: str) -> list[Transition]:
    result = cli("credit-status", workspace)
    assert result.exit_code == 0, result.output

    return transitions(result.output)


@pytest.fixture
def credit_status(billing_admin_cli: Callable[..., Result]) -> Callable[[str], list[Transition]]:
    """The transitions `billing-admin credit-status WORKSPACE` lists, newest first."""
    return lambda workspace: read_credit_status(billing_admin_cli, workspace)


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
    credit_status: Callable[[str], list[Transition]],
) -> None:
    """S1. A debit that takes a workspace from in credit to below zero, but not past its
    allowance, records one transition to `in_allowance`. A later debit that takes it past its
    allowance records one transition to `overdrawn`.

    Not asserted: that each transition carries the balance after the debit (-40, then -110) and
    the allowance in force (100). `billing-admin credit-status` is the only read the plan names,
    and it prints neither. See the report that came with these tests.
    """
    workspace = "s1-workspace"

    ingest(workspace, 40)
    assert credit_status(workspace) == [(IN_CREDIT, IN_ALLOWANCE)]

    ingest(workspace, 70)
    assert credit_status(workspace) == [(IN_ALLOWANCE, OVERDRAWN), (IN_CREDIT, IN_ALLOWANCE)]


# S2


def test_s2_a_balance_of_exactly_zero_is_in_credit_and_one_more_credit_of_debit_is_in_allowance(
    ingest: Callable[[str, int], None],
    grant: Callable[[str, int], None],
    credit_status: Callable[[str], list[Transition]],
) -> None:
    """S2. A workspace whose balance is exactly 0 is in credit. One more credit of debit makes
    it in allowance."""
    workspace = "s2-zero-workspace"
    grant(workspace, 10)

    ingest(workspace, 10)
    assert credit_status(workspace) == [], "a balance of exactly 0 is in credit"

    ingest(workspace, 1)
    assert credit_status(workspace) == [(IN_CREDIT, IN_ALLOWANCE)]


def test_s2_a_balance_of_exactly_minus_the_allowance_is_in_allowance_and_one_more_credit_of_debit_is_overdrawn(
    ingest: Callable[[str, int], None],
    credit_status: Callable[[str], list[Transition]],
) -> None:
    """S2. A workspace whose balance is exactly `-allowance` is in allowance. One more credit of
    debit makes it overdrawn."""
    workspace = "s2-allowance-workspace"

    ingest(workspace, ALLOWANCE)
    assert credit_status(workspace) == [(IN_CREDIT, IN_ALLOWANCE)], "a balance of exactly -allowance is in allowance"

    ingest(workspace, 1)
    assert credit_status(workspace) == [(IN_ALLOWANCE, OVERDRAWN), (IN_CREDIT, IN_ALLOWANCE)]


# S3


def test_s3_more_debits_in_allowance_record_no_transition(
    ingest: Callable[[str, int], None],
    credit_status: Callable[[str], list[Transition]],
) -> None:
    """S3. More debits that leave the status unchanged record no transition, in allowance."""
    workspace = "s3-in-allowance-workspace"
    ingest(workspace, 10)

    ingest(workspace, 20)
    ingest(workspace, 30)

    assert credit_status(workspace) == [(IN_CREDIT, IN_ALLOWANCE)]


def test_s3_more_debits_while_overdrawn_record_no_transition(
    ingest: Callable[[str, int], None],
    credit_status: Callable[[str], list[Transition]],
) -> None:
    """S3. More debits that leave the status unchanged record no transition, overdrawn."""
    workspace = "s3-overdrawn-workspace"
    ingest(workspace, 50)
    ingest(workspace, 60)

    ingest(workspace, 20)
    ingest(workspace, 30)

    assert credit_status(workspace) == [(IN_ALLOWANCE, OVERDRAWN), (IN_CREDIT, IN_ALLOWANCE)]


# S4


def test_s4_a_grant_bringing_an_overdrawn_workspace_within_its_allowance_records_in_allowance(
    ingest: Callable[[str, int], None],
    grant: Callable[[str, int], None],
    credit_status: Callable[[str], list[Transition]],
) -> None:
    """S4. A grant that brings an overdrawn workspace back within its allowance, but leaves it
    below zero, records one transition to `in_allowance`."""
    workspace = "s4-back-within-workspace"
    ingest(workspace, 150)

    grant(workspace, 100)

    assert credit_status(workspace) == [(OVERDRAWN, IN_ALLOWANCE), (IN_CREDIT, OVERDRAWN)]


@pytest.mark.parametrize(
    ("debited", "granted", "before"),
    [
        pytest.param(50, 50, (IN_CREDIT, IN_ALLOWANCE), id="in-allowance-to-exactly-zero"),
        pytest.param(50, 80, (IN_CREDIT, IN_ALLOWANCE), id="in-allowance-to-above-zero"),
        pytest.param(150, 150, (IN_CREDIT, OVERDRAWN), id="overdrawn-to-exactly-zero"),
        pytest.param(150, 200, (IN_CREDIT, OVERDRAWN), id="overdrawn-to-above-zero"),
    ],
)
def test_s4_a_grant_bringing_a_workspace_to_zero_or_more_records_in_credit(
    ingest: Callable[[str, int], None],
    grant: Callable[[str, int], None],
    credit_status: Callable[[str], list[Transition]],
    debited: int,
    granted: int,
    before: Transition,
) -> None:
    """S4. A grant that brings an overdrawn or in-allowance workspace to zero or more records one
    transition to `in_credit`."""
    workspace = "s4-to-credit-workspace"
    ingest(workspace, debited)

    grant(workspace, granted)

    assert credit_status(workspace) == [(before[1], IN_CREDIT), before]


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
    credit_status: Callable[[str], list[Transition]],
    debited: int,
    granted: int,
) -> None:
    """S4. A grant that leaves the status unchanged records nothing."""
    workspace = "s4-unchanged-workspace"
    if debited:
        ingest(workspace, debited)
    before = credit_status(workspace)

    grant(workspace, granted)

    assert credit_status(workspace) == before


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
    credit_status: Callable[[str], list[Transition]],
    debited: int,
) -> None:
    """S8. A negative balance within the allowance is in allowance, not overdrawn."""
    workspace = "s8-within-workspace"

    ingest(workspace, debited)

    assert credit_status(workspace) == [(IN_CREDIT, IN_ALLOWANCE)]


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
    credit_status: Callable[[str], list[Transition]],
    granted: int,
    debited: int,
) -> None:
    """S8. A balance of zero or more is in credit. With the default allowance of 100."""
    workspace = "s8-in-credit-workspace"
    grant(workspace, granted)

    ingest(workspace, debited)

    assert credit_status(workspace) == []


@pytest.mark.skip(reason="needs stage 4 writes: S8 under an allowance other than the default")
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
    ingest: Callable[[str, int], None],
    grant: Callable[[str, int], None],
    credit_status: Callable[[str], list[Transition]],
    override: str,
    granted: int,
    debited: int,
    expected: list[Transition],
) -> None:
    """S8. A negative balance within the allowance is in allowance, not overdrawn. A balance of
    zero or more is in credit, whatever the allowance.

    Needs an override, set through `PUT /workspaces/{workspace}/accounting/allowance`, which is
    stage 4. A zero allowance also checks the Behaviour rule that such a workspace is never in
    allowance.
    """
    workspace = "s8-override-workspace"
    response = client.put(
        f"/workspaces/{workspace}/accounting/allowance",
        json={"allowance": override, "reason": "s8"},
        headers={"Authorization": "Bearer your_mock_jwt_token_here"},
    )
    assert response.status_code < 300, response.text
    if granted:
        grant(workspace, granted)

    ingest(workspace, debited)

    assert credit_status(workspace) == expected


# S9


class FailingCommitSession(Session):
    """A session whose commit fails as if the database had gone away."""

    def commit(self) -> None:
        raise OperationalError("COMMIT", None, Exception("injected by the test"))


def test_s9_an_ingested_debit_whose_transaction_rolls_back_records_no_transition(
    rated: None,
    db_connection: Connection,
    ingest: Callable[[str, int], None],
    credit_status: Callable[[str], list[Transition]],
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
    assert credit_status(workspace) == []

    ingest(workspace, 10)

    assert credit_status(workspace) == [(IN_CREDIT, IN_ALLOWANCE)]


def test_s9_a_grant_whose_transaction_rolls_back_records_no_transition(
    db_session_factory: sessionmaker[Session],
    ingest: Callable[[str, int], None],
    credit_status: Callable[[str], list[Transition]],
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

    assert credit_status(workspace) == [(IN_CREDIT, IN_ALLOWANCE)]

    with db_session_factory() as session:
        CreditLedgerTransaction.record_grant(session, workspace=workspace, credits=Decimal(60), reason="s9")
        settle_credit_status(session, [workspace])
        session.commit()

    assert credit_status(workspace) == [(IN_ALLOWANCE, IN_CREDIT), (IN_CREDIT, IN_ALLOWANCE)]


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
    credit_status: Callable[[str], list[Transition]],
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
    before = credit_status(workspace)

    writers[writer](workspace, credits)

    assert credit_status(workspace) == [expected, *before]


# S11


@pytest.mark.parametrize(
    "batch_args",
    [
        pytest.param((), id="one-batch"),
        pytest.param(("--batch", "1"), id="a-batch-per-event"),
    ],
)
def test_s11_recharge_records_at_most_one_transition_per_workspace_per_run(
    ingest: Callable[[str, int], None],
    grant: Callable[[str, int], None],
    uncharged_event: Callable[[str, int], None],
    recharge: Callable[..., None],
    credit_status: Callable[[str], list[Transition]],
    batch_args: tuple[str, ...],
) -> None:
    """S11. `billing-admin recharge` records at most one transition per workspace per run, even
    when it writes many debits for that workspace. The transition goes from the status before
    the run to the status after it, even if the run crossed more than one line.

    Three workspaces in one run: one crosses both lines, one starts in allowance and crosses the
    allowance, one starts in credit and only crosses zero.

    The `a-batch-per-event` case holds the plan to "per run" when the run commits once per
    batch. See the report that came with these tests: the plan owner may decide that S11 holds
    per batch instead, and that case would change.
    """
    across_both = "s11-across-both-workspace"
    across_allowance = "s11-across-allowance-workspace"
    across_zero = "s11-across-zero-workspace"

    ingest(across_allowance, 50)
    grant(across_zero, 100)
    for _ in range(5):
        uncharged_event(across_both, 30)
    for _ in range(4):
        uncharged_event(across_allowance, 20)
    for _ in range(3):
        uncharged_event(across_zero, 40)

    recharge(*batch_args)

    assert credit_status(across_both) == [(IN_CREDIT, OVERDRAWN)]
    assert credit_status(across_allowance) == [(IN_ALLOWANCE, OVERDRAWN), (IN_CREDIT, IN_ALLOWANCE)]
    assert credit_status(across_zero) == [(IN_CREDIT, IN_ALLOWANCE)]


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
    ("workspace", "starting", "each", "before", "expected"),
    [
        pytest.param(
            "s12-neither-alone-workspace",
            10,
            6,
            [],
            (IN_CREDIT, IN_ALLOWANCE),
            id="across-zero-neither-alone",
        ),
        pytest.param(
            "s12-each-alone-workspace",
            0,
            5,
            [],
            (IN_CREDIT, IN_ALLOWANCE),
            id="across-zero-each-alone",
        ),
        pytest.param(
            "s12-allowance-workspace",
            -95,
            3,
            [(IN_CREDIT, IN_ALLOWANCE)],
            (IN_ALLOWANCE, OVERDRAWN),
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
    """
    cli = cli_runner_on(committing_engine, monkeypatch)

    if starting > 0:
        grant_with(cli, workspace, starting)
    elif starting < 0:
        failures = consume(sessionmaker(bind=committing_engine), a_usage_message(workspace, -starting))
        assert not failures.any_permanent()
        assert not failures.any_temporary()
    assert read_credit_status(cli, workspace) == before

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

    assert read_credit_status(cli, workspace) == [expected, *before]


# S13


def test_s13_credit_status_lists_every_transition_of_the_workspace_newest_first(
    ingest: Callable[[str, int], None],
    grant: Callable[[str, int], None],
    billing_admin_cli: Callable[..., Result],
) -> None:
    """S13. `billing-admin credit-status` lists every transition recorded for the workspace,
    newest first, with its previous status, its status, and whether and when it was published.

    Another workspace's transitions are not listed. Nothing is published in stage 3, as the relay
    is stage 6, so of publication only the presence of the published column is checked: the
    plan does not say how an unpublished transition is shown. See the report that came with
    these tests.
    """
    workspace = "s13-workspace"
    other = "s13-other-workspace"
    ingest(workspace, 10)
    ingest(workspace, 100)
    grant(workspace, 200)
    ingest(other, 500)

    result = billing_admin_cli("credit-status", workspace)

    assert result.exit_code == 0, result.output
    assert transitions(result.output) == [
        (OVERDRAWN, IN_CREDIT),
        (IN_ALLOWANCE, OVERDRAWN),
        (IN_CREDIT, IN_ALLOWANCE),
    ]
    assert "published" in result.output.lower(), result.output


def test_s13_credit_status_lists_nothing_for_a_workspace_with_no_transition(
    ingest: Callable[[str, int], None],
    billing_admin_cli: Callable[..., Result],
) -> None:
    """S13. A workspace with no recorded transition has nothing to list.

    The exit status is not asserted: the plan does not say whether this is an error.
    """
    ingest("s13-other-workspace", 500)

    result = billing_admin_cli("credit-status", "s13-quiet-workspace")

    assert "No such command" not in result.output, result.output
    assert transitions(result.output) == []


# S15


def test_s15_each_transition_records_the_status_it_left(
    ingest: Callable[[str, int], None],
    grant: Callable[[str, int], None],
    credit_status: Callable[[str], list[Transition]],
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

    listed = credit_status(workspace)

    assert listed == [
        (IN_CREDIT, OVERDRAWN),
        (IN_ALLOWANCE, IN_CREDIT),
        (OVERDRAWN, IN_ALLOWANCE),
        (IN_ALLOWANCE, OVERDRAWN),
        (IN_CREDIT, IN_ALLOWANCE),
    ]
    oldest_first = list(reversed(listed))
    assert oldest_first[0].previous_status == IN_CREDIT
    for earlier, later in pairwise(oldest_first):
        assert later.previous_status == earlier.status
    assert all(transition.previous_status != transition.status for transition in listed)


# S16


def test_s16_one_debit_past_the_allowance_records_one_transition_from_in_credit_to_overdrawn(
    ingest: Callable[[str, int], None],
    credit_status: Callable[[str], list[Transition]],
) -> None:
    """S16. One debit that takes an in-credit workspace past its allowance records one
    transition, from `in_credit` to `overdrawn`, and none to `in_allowance`."""
    workspace = "s16-debit-workspace"

    ingest(workspace, ALLOWANCE + 1)

    assert credit_status(workspace) == [(IN_CREDIT, OVERDRAWN)]


@pytest.mark.parametrize("granted", [ALLOWANCE + 1, ALLOWANCE + 50], ids=["to-exactly-zero", "to-above-zero"])
def test_s16_one_grant_from_overdrawn_to_zero_or_more_records_one_transition_to_in_credit(
    ingest: Callable[[str, int], None],
    grant: Callable[[str, int], None],
    credit_status: Callable[[str], list[Transition]],
    granted: int,
) -> None:
    """S16. One grant that takes an overdrawn workspace to zero or more records one transition,
    from `overdrawn` to `in_credit`."""
    workspace = "s16-grant-workspace"
    ingest(workspace, ALLOWANCE + 1)

    grant(workspace, granted)

    assert credit_status(workspace) == [(OVERDRAWN, IN_CREDIT), (IN_CREDIT, OVERDRAWN)]
