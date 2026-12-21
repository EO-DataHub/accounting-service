"""Granting credits over HTTP, and `billing-admin grant --id`, against a real database.

Validation and authorisation are in tests/test_grant_endpoint.py. Every request here is made
as a hub admin whose token carries a `sub`, which the grant records as `created_by`.
"""

from collections.abc import Callable
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

import pytest
from click.testing import CliRunner, Result
from fastapi.testclient import TestClient
from sqlalchemy import Connection
from sqlalchemy.orm import Session, sessionmaker
from sqlmodel import col, select

from accounting_service import db, models
from accounting_service.models import CreditLedgerTransaction
from dev import billing_admin
from tests.conftest import HUB_ADMIN_SUB, TOKEN_HUB_ADMIN_WITH_SUB

AUTH_HEADERS = {"Authorization": "Bearer not-checked"}
WORKSPACE = "grant-workspace"
OTHER_WORKSPACE = "other-grant-workspace"


@pytest.fixture
def api(client: TestClient, authenticate_as: Callable[[dict[str, Any]], None]) -> TestClient:
    authenticate_as(TOKEN_HUB_ADMIN_WITH_SUB)
    return client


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


def test_stage1_a_hub_admin_grant_is_recorded_once_and_returns_201_with_the_new_balance(
    api: TestClient, db_session: Session
) -> None:
    CreditLedgerTransaction.record_grant(db_session, workspace=WORKSPACE, credits=Decimal("10.5"), reason="earlier")
    db_session.commit()
    grant_id = uuid4()

    response = put_grant(api, grant_id, credits="250.125", reason="welcome credits")

    assert response.status_code == 201, response.text
    body = response.json()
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


def test_stage1_repeating_the_same_grant_returns_200_with_the_same_grant_and_the_balance_unchanged(
    api: TestClient, db_session: Session
) -> None:
    grant_id = uuid4()
    first = put_grant(api, grant_id)
    assert first.status_code == 201, first.text

    again = put_grant(api, grant_id)

    assert again.status_code == 200, again.text
    assert again.json() == first.json()
    assert len(ledger(db_session)) == 1
    assert balance(db_session) == Decimal(250)


@pytest.mark.parametrize(
    "conflicting",
    [
        pytest.param({"workspace": OTHER_WORKSPACE}, id="another-workspace"),
        pytest.param({"credits": "251"}, id="another-amount"),
        pytest.param({"reason": "top-up"}, id="another-reason"),
    ],
)
def test_stage1_reusing_a_grant_id_with_different_content_is_a_409_and_changes_nothing(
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


def test_stage1_reusing_the_id_of_a_transaction_that_is_not_a_grant_is_a_409_and_changes_nothing(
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
def test_stage1_a_grant_back_above_zero_records_an_in_credit_transition_in_the_same_commit(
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


def test_stage2_billing_admin_grant_with_the_same_id_twice_grants_once(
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
