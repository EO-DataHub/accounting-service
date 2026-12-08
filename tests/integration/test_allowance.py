"""Acceptance tests for T16 stage 2: reading the allowance.

From docs/plans/credit-status-transitions.md. Stage 2 covers A1, A9, A10, and the read halves of
A7 and A8. The writes (the `PUT` and `DELETE` endpoints, `set-allowance` and `clear-allowance`)
are stage 4, so a test that needs an override or a change in the history is skipped until then.

These run against a database migrated by alembic, not one built by `create_all`. The default
allowance is seeded by the stage 2 migration (A9), and `create_all` runs no migration, so the
default would not exist. The fixtures below migrate a second database in the session's
container once, and give each test a transaction on it that is rolled back afterwards.

Allowances are compared as `Decimal(str(value))`, which accepts a JSON string or a JSON number.
The plan fixes the message contract's `allowance` as a decimal string but does not fix the HTTP
representation, so these tests do not either.

The CLI is driven through its real argument parsing with CliRunner, because the plan names the
command line and not the Python function behind it. The `cli` group opens its session on
`db.get_engine()`, so that is pointed at the test's connection for the duration.
"""

import os
import re
import subprocess
import sys
from collections.abc import Callable, Iterator
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner, Result
from fastapi.testclient import TestClient
from sqlalchemy import Connection, Engine, create_engine, text
from sqlalchemy.orm import Session
from testcontainers.community.postgres import PostgresContainer

from accounting_service import db
from accounting_service.app.app import app as fastapi_app
from accounting_service.app.authz import decode_jwt_token
from dev import billing_admin
from tests.conftest import (
    TOKEN_ADMIN,
    TOKEN_HUB_ADMIN,
    TOKEN_MEMBER,
    TOKEN_NO_REALM_ACCESS,
    TOKEN_OWNER,
    TOKEN_STRANGER,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
MIGRATED_DATABASE = "allowance_migrated"
AUTH_HEADERS = {"Authorization": "Bearer your_mock_jwt_token_here"}

# The default allowance at release (Behaviour, and A9).
SEEDED_DEFAULT = Decimal(100)

DEFAULT_ALLOWANCE = "/accounting/allowance/default"


def workspace_allowance(workspace: str) -> str:
    return f"/workspaces/{workspace}/accounting/allowance"


def as_decimal(value: object) -> Decimal:
    """A JSON allowance as a Decimal, whether it arrived as a string or a number.

    See the module docstring: the plan does not say which the HTTP reads use.
    """
    assert value is not None, "expected a finite allowance, got null (unlimited)"
    assert not isinstance(value, bool)

    return Decimal(str(value))


@pytest.fixture(scope="session")
def migrated_engine(postgres_container: PostgresContainer) -> Iterator[Engine]:
    """An engine on a database that alembic has migrated from empty to head.

    A second database in the session's container rather than a container of its own, so the
    suite starts one PostgreSQL. alembic runs in a subprocess, as in dev/check_migrations.py:
    alembic/env.py reads the database address from the settings, and the settings in this
    process already point at the `create_all` database.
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
        connection.execute(text(f"DROP DATABASE IF EXISTS {MIGRATED_DATABASE}"))
        connection.execute(text(f"CREATE DATABASE {MIGRATED_DATABASE}"))
    admin.dispose()

    env = dict(os.environ) | {
        "SQL_DRIVER": "postgresql+psycopg",
        "SQL_HOST": host,
        "SQL_PORT": port,
        "SQL_USER": user,
        "SQL_PASSWORD": password,
        "SQL_DATABASE": MIGRATED_DATABASE,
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

    engine = create_engine(f"postgresql+psycopg://{user}:{password}@{host}:{port}/{MIGRATED_DATABASE}")
    yield engine
    engine.dispose()


@pytest.fixture
def migrated_connection(migrated_engine: Engine) -> Iterator[Connection]:
    """A connection to the migrated database, in a transaction rolled back after the test."""
    connection = migrated_engine.connect()
    transaction = connection.begin()

    try:
        yield connection
    finally:
        transaction.rollback()
        connection.close()


@pytest.fixture
def migrated_session(migrated_connection: Connection) -> Iterator[Session]:
    """A session joined to the test's transaction, as `db_session` is for the other database."""
    with Session(bind=migrated_connection, join_transaction_mode="create_savepoint") as session:
        yield session


@pytest.fixture
def api(migrated_session: Session) -> Iterator[TestClient]:
    """A test client on the migrated database, authenticated as a hub_admin until told otherwise."""

    def override_get_db() -> Iterator[Session]:
        yield migrated_session

    fastapi_app.dependency_overrides[db.get_session] = override_get_db
    fastapi_app.dependency_overrides[decode_jwt_token] = lambda: TOKEN_HUB_ADMIN

    yield TestClient(fastapi_app)

    fastapi_app.dependency_overrides.clear()


@pytest.fixture
def claims(api: TestClient) -> Callable[[dict[str, Any]], None]:
    """Replace the token claims the API sees. The counterpart of `authenticate_as`."""

    def _claims(token: dict[str, Any]) -> None:
        fastapi_app.dependency_overrides[decode_jwt_token] = lambda: token

    return _claims


@pytest.fixture
def billing_admin_cli(migrated_connection: Connection, monkeypatch: pytest.MonkeyPatch) -> Callable[..., Result]:
    """Run `billing-admin ARGS...` against the migrated database, inside the test's transaction.

    A session bound to a connection already in a transaction does not commit that transaction,
    so whatever the command writes is rolled back with the test.
    """
    monkeypatch.setattr(db, "get_engine", lambda: migrated_connection)
    runner = CliRunner()

    def _run(*args: str) -> Result:
        return runner.invoke(billing_admin.cli, list(args), catch_exceptions=False)

    return _run


def mentions_amount(output: str, amount: Decimal) -> bool:
    """Whether `output` shows `amount` as a number, with or without trailing decimal zeros."""
    whole = format(amount.normalize(), "f")
    return re.search(rf"(?<![\d.]){re.escape(whole)}(\.0+)?(?![\d.])", output) is not None


# A9


def test_a9_a_newly_migrated_database_has_a_default_allowance_of_100(api: TestClient) -> None:
    """A9. On a newly migrated database the default allowance is 100.

    Read through `GET /accounting/allowance/default`, whose body is `{allowance}`.
    """
    response = api.get(DEFAULT_ALLOWANCE, headers=AUTH_HEADERS)

    assert response.status_code == 200, response.text
    body = response.json()
    assert set(body) == {"allowance"}
    assert as_decimal(body["allowance"]) == SEEDED_DEFAULT


def test_a9_billing_admin_allowance_default_prints_100_on_a_newly_migrated_database(
    billing_admin_cli: Callable[..., Result],
) -> None:
    """A9, through `billing-admin allowance --default`, which prints the effective default."""
    result = billing_admin_cli("allowance", "--default")

    assert result.exit_code == 0, result.output
    assert mentions_amount(result.output, SEEDED_DEFAULT), result.output


# A1


def test_a1_a_workspace_with_no_override_reports_the_default_with_source_default(api: TestClient) -> None:
    """A1. A workspace with no override reports the default allowance with `source: default`.

    No override can exist yet: setting one is stage 4. The workspace's allowance must equal
    whatever the default read returns, and on a newly migrated database that is 100 (A9).
    """
    default = api.get(DEFAULT_ALLOWANCE, headers=AUTH_HEADERS)
    assert default.status_code == 200, default.text

    response = api.get(workspace_allowance("workspace1"), headers=AUTH_HEADERS)

    assert response.status_code == 200, response.text
    body = response.json()
    assert set(body) == {"allowance", "source"}
    assert body["source"] == "default"
    assert as_decimal(body["allowance"]) == as_decimal(default.json()["allowance"])
    assert as_decimal(body["allowance"]) == SEEDED_DEFAULT


def test_a1_billing_admin_allowance_prints_the_default_for_a_workspace_with_no_override(
    billing_admin_cli: Callable[..., Result],
) -> None:
    """A1, through `billing-admin allowance WORKSPACE`, which prints the effective allowance."""
    result = billing_admin_cli("allowance", "workspace1")

    assert result.exit_code == 0, result.output
    assert mentions_amount(result.output, SEEDED_DEFAULT), result.output


@pytest.mark.skip(reason="needs stage 4 writes: A1, a workspace without an override while another has one")
def test_a1_an_override_on_one_workspace_does_not_reach_another(api: TestClient) -> None:
    """A1. A workspace with no override reports the default, even when another workspace has one."""
    response = api.put(
        workspace_allowance("workspace2"),
        json={"allowance": "250", "reason": "a1-other"},
        headers=AUTH_HEADERS,
    )
    assert response.status_code == 200, response.text

    response = api.get(workspace_allowance("workspace1"), headers=AUTH_HEADERS)

    assert response.status_code == 200, response.text
    assert response.json()["source"] == "default"
    assert as_decimal(response.json()["allowance"]) == SEEDED_DEFAULT


# A7, read half


@pytest.mark.parametrize(
    ("token", "workspace"),
    [
        pytest.param(TOKEN_MEMBER, "workspace1", id="a-member"),
        pytest.param(TOKEN_ADMIN, "workspace1", id="a-workspace-admin"),
        pytest.param(TOKEN_OWNER, "workspace2", id="a-workspace-owner"),
    ],
)
def test_a7_a_member_can_read_their_workspaces_allowance(
    api: TestClient,
    claims: Callable[[dict[str, Any]], None],
    token: dict[str, Any],
    workspace: str,
) -> None:
    """A7, read half. A member can read their workspace's allowance.

    An admin or owner of the workspace is at least a member, as for every other workspace read.
    """
    claims(token)

    response = api.get(workspace_allowance(workspace), headers=AUTH_HEADERS)

    assert response.status_code == 200, response.text
    assert response.json()["source"] == "default"


@pytest.mark.parametrize(
    ("token", "workspace"),
    [
        pytest.param(TOKEN_STRANGER, "workspace1", id="a-user-of-no-workspace"),
        pytest.param(TOKEN_MEMBER, "workspace2", id="a-member-of-another-workspace"),
    ],
)
def test_a7_a_non_member_is_refused_the_allowance(
    api: TestClient,
    claims: Callable[[dict[str, Any]], None],
    token: dict[str, Any],
    workspace: str,
) -> None:
    """A7, read half. A non-member is refused. Refused is 401, as for other authorisation failures."""
    claims(token)

    response = api.get(workspace_allowance(workspace), headers=AUTH_HEADERS)

    assert response.status_code == 401


# A8, read half


@pytest.mark.parametrize(
    "token",
    [
        pytest.param(TOKEN_HUB_ADMIN, id="a-hub-admin"),
        pytest.param(TOKEN_MEMBER, id="a-member"),
        pytest.param(TOKEN_STRANGER, id="a-user-of-no-workspace"),
        pytest.param(TOKEN_NO_REALM_ACCESS, id="a-token-with-no-roles"),
    ],
)
def test_a8_any_valid_token_can_read_the_default(
    api: TestClient,
    claims: Callable[[dict[str, Any]], None],
    token: dict[str, Any],
) -> None:
    """A8, read half. Any valid token can read the default.

    That a request with no token is refused is covered by
    `test_only_public_routes_answer_without_a_token` in test_api.py, which lists this route.
    """
    claims(token)

    response = api.get(DEFAULT_ALLOWANCE, headers=AUTH_HEADERS)

    assert response.status_code == 200, response.text
    assert as_decimal(response.json()["allowance"]) == SEEDED_DEFAULT


# A10


@pytest.mark.skip(reason="needs stage 4 writes: A10, overrides and removals to list")
def test_a10_billing_admin_allowance_lists_every_set_and_removal_newest_first(
    api: TestClient,
    billing_admin_cli: Callable[..., Result],
) -> None:
    """A10. `billing-admin allowance` lists every set and removal for the workspace, including
    the ones a later change replaced, newest first, each with its actor, time and reason.

    Only the reasons and their order are asserted. The plan does not say what identifies the
    actor of an HTTP write or of a CLI write, nor how the time is printed: see the report that
    came with these tests. Stage 4 must settle that and extend this test before unskipping it.
    """
    writes = [
        ("PUT", {"allowance": "250", "reason": "a10-first"}),
        ("PUT", {"allowance": "50", "reason": "a10-second"}),
        ("DELETE", {"reason": "a10-removed"}),
        ("PUT", {"allowance": None, "reason": "a10-unlimited"}),
    ]
    for method, payload in writes:
        if method == "PUT":
            response = api.put(workspace_allowance("workspace1"), json=payload, headers=AUTH_HEADERS)
        else:
            response = api.delete(workspace_allowance("workspace1"), params=payload, headers=AUTH_HEADERS)
        assert response.status_code < 300, response.text

    result = billing_admin_cli("allowance", "workspace1")

    assert result.exit_code == 0, result.output
    positions = [result.output.find(payload["reason"]) for _method, payload in writes]
    assert all(position >= 0 for position in positions), result.output
    assert positions == sorted(positions, reverse=True), "changes are not listed newest first"


@pytest.mark.skip(reason="needs stage 4 writes: A10, changes to the default to list")
def test_a10_billing_admin_allowance_default_lists_every_change_to_the_default_newest_first(
    api: TestClient,
    billing_admin_cli: Callable[..., Result],
) -> None:
    """A10, for `--default`. Every change to the default is listed, newest first, with its reason."""
    reasons = ["a10-default-first", "a10-default-second"]
    for amount, reason in zip(["150", "75"], reasons, strict=True):
        response = api.put(DEFAULT_ALLOWANCE, json={"allowance": amount, "reason": reason}, headers=AUTH_HEADERS)
        assert response.status_code < 300, response.text

    result = billing_admin_cli("allowance", "--default")

    assert result.exit_code == 0, result.output
    assert mentions_amount(result.output, Decimal(75)), result.output
    positions = [result.output.find(reason) for reason in reasons]
    assert all(position >= 0 for position in positions), result.output
    assert positions == sorted(positions, reverse=True), "changes are not listed newest first"
