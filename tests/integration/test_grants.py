"""Granting credits over HTTP, and `billing-admin grant --id`, against a real database.

Validation and authorisation are in tests/test_grant_endpoint.py. Every request here is made
as a hub admin whose token carries a `sub`, which the grant records as `created_by`.
"""

import time
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

import pytest
from click.testing import CliRunner, Result
from fastapi.testclient import TestClient
from sqlalchemy import Connection, Engine, text
from sqlalchemy.orm import Session, sessionmaker
from sqlmodel import col, select
from testcontainers.community.postgres import PostgresContainer

from accounting_service import db, models
from accounting_service.models import CreditLedgerTransaction
from dev import billing_admin
from tests.conftest import HUB_ADMIN_SUB, TOKEN_HUB_ADMIN_WITH_SUB
from tests.integration.conftest import migrated_database

AUTH_HEADERS = {"Authorization": "Bearer not-checked"}
WORKSPACE = "grant-workspace"
OTHER_WORKSPACE = "other-grant-workspace"
CONCURRENT_GRANTS_DATABASE = "concurrent_grants"


@pytest.fixture
def api(client: TestClient, authenticate_as: Callable[[dict[str, Any]], None]) -> TestClient:
    authenticate_as(TOKEN_HUB_ADMIN_WITH_SUB)
    return client


@pytest.fixture(scope="module")
def committing_engine(postgres_container: PostgresContainer) -> Iterator[Engine]:
    with migrated_database(postgres_container, CONCURRENT_GRANTS_DATABASE) as engine:
        yield engine


@pytest.fixture
def billing_admin_cli(db_connection: Connection, monkeypatch: pytest.MonkeyPatch) -> Callable[..., Result]:
    """`billing-admin` inside the test's transaction, so what it writes is rolled back."""
    monkeypatch.setattr(db, "get_engine", lambda: db_connection)
    runner = CliRunner()

    def _run(*args: str) -> Result:
        return runner.invoke(billing_admin.cli, list(args), catch_exceptions=False)

    return _run


def put_grant(
    api: TestClient, grant_id: UUID, credits: str = "250", reason: str = "welcome credits", workspace: str = WORKSPACE
) -> Any:  # noqa: ANN401 - the test client's response type
    return api.put(
        f"/workspaces/{workspace}/accounting/grants/{grant_id}",
        json={"credits": credits, "reason": reason},
        headers=AUTH_HEADERS,
    )


def ledger(session: Session, workspace: str = WORKSPACE) -> list[CreditLedgerTransaction]:
    session.expire_all()
    return list(
        session.execute(select(CreditLedgerTransaction).where(col(CreditLedgerTransaction.workspace) == workspace))
        .scalars()
        .all()
    )


def balance(session: Session, workspace: str = WORKSPACE) -> Decimal:
    return CreditLedgerTransaction.balance(session, workspace)


def statuses(session: Session, workspace: str) -> list[tuple[str, str]]:
    session.expire_all()
    return [(t.previous_status, t.status) for t in models.credit_status_transitions(session, workspace)]


def debit(session: Session, workspace: str, credits: Decimal) -> None:
    """Take credits out of a workspace by reversing a grant of them, and settle, as a writer does."""
    granted = CreditLedgerTransaction.record_grant(session, workspace=workspace, credits=credits, reason="setup")
    session.add(
        CreditLedgerTransaction(
            workspace=workspace,
            transaction_type=models.TransactionType.REVERSAL,
            credits=-2 * credits,
            reverses_id=granted.uuid,
            reason="setup",
            occurred_at=granted.occurred_at,
        )
    )
    session.flush()
    models.settle_credit_status(session, [workspace])
    session.commit()


def test_grant_is_recorded_once_and_a_repeat_returns_the_same_grant(api: TestClient, db_session: Session) -> None:
    CreditLedgerTransaction.record_grant(db_session, workspace=WORKSPACE, credits=Decimal("10.5"), reason="earlier")
    db_session.commit()
    grant_id = uuid4()

    first = put_grant(api, grant_id, credits="250.125", reason="welcome credits")

    assert first.status_code == 201, first.text
    body = first.json()
    assert body["uuid"] == str(grant_id)
    assert body["workspace"] == WORKSPACE
    assert body["credits"] == "250.125"
    assert body["reason"] == "welcome credits"
    assert body["created_by"] == HUB_ADMIN_SUB
    assert body["occurred_at"]
    assert body["balance"] == "260.625"

    recorded = [row for row in ledger(db_session) if row.uuid == grant_id]
    assert len(recorded) == 1
    assert recorded[0].transaction_type == models.TransactionType.GRANT
    assert recorded[0].credits == Decimal("250.125")
    assert recorded[0].reason == "welcome credits"
    assert recorded[0].created_by == UUID(HUB_ADMIN_SUB)
    assert balance(db_session) == Decimal("260.625")

    again = put_grant(api, grant_id, credits="250.125", reason="welcome credits")

    assert again.status_code == 200, again.text
    assert again.json() == first.json()
    assert len(ledger(db_session)) == 2
    assert balance(db_session) == Decimal("260.625")


@pytest.mark.parametrize(
    "conflicting",
    [
        pytest.param({"workspace": OTHER_WORKSPACE}, id="another-workspace"),
        pytest.param({"credits": "251"}, id="another-amount"),
        pytest.param({"reason": "top-up"}, id="another-reason"),
    ],
)
def test_grant_id_reused_with_different_content_is_a_409_and_changes_nothing(
    api: TestClient, db_session: Session, conflicting: dict[str, str]
) -> None:
    grant_id = uuid4()
    assert put_grant(api, grant_id).status_code == 201

    response = put_grant(api, grant_id, **conflicting)

    assert response.status_code == 409, response.text
    assert len(ledger(db_session)) == 1
    assert ledger(db_session, OTHER_WORKSPACE) == []
    assert balance(db_session) == Decimal(250)
    assert balance(db_session, OTHER_WORKSPACE) == Decimal(0)


def test_grant_id_of_a_transaction_that_is_not_a_grant_is_a_409_and_changes_nothing(
    api: TestClient, db_session: Session
) -> None:
    debit(db_session, WORKSPACE, Decimal(40))
    reversal = next(row for row in ledger(db_session) if row.transaction_type != models.TransactionType.GRANT)
    before = len(ledger(db_session))

    response = put_grant(api, reversal.uuid, credits="40", reason="setup")

    assert response.status_code == 409, response.text
    assert len(ledger(db_session)) == before
    assert balance(db_session) == Decimal(-40)


@pytest.mark.parametrize(
    ("debited", "status_before"),
    [
        pytest.param(Decimal(150), "overdrawn", id="from-overdrawn"),
        pytest.param(Decimal(40), "in_allowance", id="from-in-allowance"),
    ],
)
def test_grant_back_above_zero_records_an_in_credit_transition_in_the_same_commit(
    api: TestClient, db_session: Session, debited: Decimal, status_before: str
) -> None:
    workspace = f"transition-{status_before}"
    debit(db_session, workspace, debited)
    assert statuses(db_session, workspace)[-1] == ("in_credit", status_before)

    commits = 0
    original_commit = db_session.commit

    def counting_commit() -> None:
        nonlocal commits
        commits += 1
        original_commit()

    db_session.commit = counting_commit  # type: ignore[method-assign]
    try:
        response = put_grant(api, uuid4(), credits=str(debited + 10), workspace=workspace)
    finally:
        db_session.commit = original_commit  # type: ignore[method-assign]

    assert response.status_code == 201, response.text
    assert commits == 1
    assert statuses(db_session, workspace)[-1] == (status_before, "in_credit")


def test_billing_admin_grant_with_the_same_id_twice_grants_once(
    billing_admin_cli: Callable[..., Result], db_session_factory: sessionmaker[Session]
) -> None:
    grant_id = uuid4()
    args = ("grant", "--workspace", WORKSPACE, "--amount", "75", "--reason", "cli top-up", "--id", str(grant_id))

    first = billing_admin_cli(*args)
    again = billing_admin_cli(*args)

    assert first.exit_code == 0, first.output
    assert again.exit_code == 0, again.output
    with db_session_factory() as session:
        rows = ledger(session)
        assert [row.uuid for row in rows] == [grant_id]
        assert rows[0].reason == "cli top-up"
        assert balance(session) == Decimal(75)


def wait_until_a_session_waits_on_a_lock(engine: Engine, timeout: float = 10) -> None:
    deadline = time.monotonic() + timeout
    with engine.connect() as connection:
        while time.monotonic() < deadline:
            waiting = connection.execute(
                text("SELECT count(*) FROM pg_stat_activity WHERE datname = :db AND wait_event_type = 'Lock'"),
                {"db": CONCURRENT_GRANTS_DATABASE},
            ).scalar_one()
            if waiting:
                return
            connection.rollback()
            time.sleep(0.05)
    pytest.fail("the second grant never waited on the first")


def test_grant_under_one_id_from_two_sessions_at_once_is_recorded_once(committing_engine: Engine) -> None:
    """The second session inserts while the first holds its insert uncommitted, so its own
    look-up found nothing and the primary key is what stops a second row.
    """
    grant_id = uuid4()
    workspace = "concurrent-grant-workspace"
    grant = {"grant_id": grant_id, "workspace": workspace, "credits": Decimal(250), "reason": "welcome credits"}

    def grant_in_its_own_session() -> tuple[UUID, str, Decimal, str | None, bool]:
        with Session(committing_engine) as session:
            transaction, created = models.grant_credits(session, **grant)
            session.commit()
            return transaction.uuid, transaction.workspace, transaction.credits, transaction.reason, created

    with Session(committing_engine) as first, ThreadPoolExecutor(max_workers=1) as pool:
        first_grant, first_created = models.grant_credits(first, **grant)
        first_seen = (first_grant.uuid, first_grant.workspace, first_grant.credits, first_grant.reason)

        second = pool.submit(grant_in_its_own_session)
        wait_until_a_session_waits_on_a_lock(committing_engine)
        first.commit()

        *second_seen, second_created = second.result(timeout=30)

    assert (first_created, second_created) == (True, False)
    assert tuple(second_seen) == first_seen
    with Session(committing_engine) as session:
        rows = ledger(session, workspace)
        assert [row.uuid for row in rows] == [grant_id]
        assert balance(session, workspace) == Decimal(250)
