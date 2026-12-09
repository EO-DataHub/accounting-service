"""Acceptance tests for T16 stages 2 and 4: reading and writing the allowance.

From docs/plans/credit-status-transitions.md. Stage 2 covers A1, A9, A10, and the read halves of
A7 and A8. Stage 4 adds the writes - the `PUT` and `DELETE` endpoints, `set-allowance` and
`clear-allowance` - and covers A2-A8 and A10-A14. The credit status side of stage 4 (S5-S7,
S14, and the allowance half of S10) is in test_credit_status.py, beside the ledger writers.

**Writes.** Over HTTP as a `hub_admin` whose token carries a `sub`, because an HTTP write records
the token's `sub` as its actor and refuses a token without one (A13). Through the CLI with or
without `--by`. A write's success code is only checked to be 2xx, because the plan says what a
write returns but not its status code.

**"Nothing is recorded".** Checked through the history read, `billing-admin allowance`, whose
whole output must be the same after the refused write as before it. Its output lists every change
with its time, so a new row of any kind would change it. The `GET` is checked as well.

**Actors.** `billing-admin allowance` prints each change on one line, so the line holding a
change's reason is the change. The actor is checked by finding its UUID on that line, and "no
actor" by finding no UUID on it. How the time is printed is not fixed by the plan, so it is not
checked.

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
from uuid import uuid4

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
    HUB_ADMIN_SUB,
    TOKEN_ADMIN,
    TOKEN_HUB_ADMIN,
    TOKEN_HUB_ADMIN_WITH_SUB,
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
    """A test client on the migrated database, authenticated as a hub_admin until told otherwise.

    The hub_admin's token carries a `sub`, so that the allowance writes can record it (A13).
    """

    def override_get_db() -> Iterator[Session]:
        yield migrated_session

    fastapi_app.dependency_overrides[db.get_session] = override_get_db
    fastapi_app.dependency_overrides[decode_jwt_token] = lambda: TOKEN_HUB_ADMIN_WITH_SUB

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

    COLUMNS is widened so that Rich does not fold a cell of the history table across lines:
    the tests find a change by the line its reason is on.
    """
    monkeypatch.setattr(db, "get_engine", lambda: migrated_connection)
    monkeypatch.setenv("COLUMNS", "250")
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


# Stage 4: helpers for the writes

# The actor a CLI write names with `--by` (A13). Any UUID other than HUB_ADMIN_SUB, so that the
# two cannot be mistaken for each other in the history.
CLI_ACTOR = "3b8e2f61-5c4d-4a7e-9f12-6d0c8b1a7e53"

# What the TestClient returns. starlette imports httpx2 when it is installed and httpx otherwise,
# so neither module's Response names it reliably.
HttpResponse = Any

UUID_PATTERN = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.IGNORECASE)


def put_override(api: TestClient, workspace: str, allowance: str | None, reason: str) -> HttpResponse:
    """`PUT /workspaces/{workspace}/accounting/allowance`. `None` sets it to unlimited."""
    return api.put(
        workspace_allowance(workspace), json={"allowance": allowance, "reason": reason}, headers=AUTH_HEADERS
    )


def delete_override(api: TestClient, workspace: str, reason: str) -> HttpResponse:
    """`DELETE /workspaces/{workspace}/accounting/allowance?reason=...`."""
    return api.delete(workspace_allowance(workspace), params={"reason": reason}, headers=AUTH_HEADERS)


def put_default(api: TestClient, allowance: str | None, reason: str) -> HttpResponse:
    """`PUT /accounting/allowance/default`."""
    return api.put(DEFAULT_ALLOWANCE, json={"allowance": allowance, "reason": reason}, headers=AUTH_HEADERS)


def written(response: HttpResponse) -> dict[str, Any]:
    """The body of a write that succeeded. The plan does not fix the 2xx code, only the body."""
    assert 200 <= response.status_code < 300, f"{response.status_code}: {response.text}"
    return response.json()


def succeeded(result: Result) -> None:
    assert result.exit_code == 0, result.output


def read_allowance(api: TestClient, workspace: str) -> dict[str, Any]:
    """`GET /workspaces/{workspace}/accounting/allowance`, as whoever the API currently sees."""
    response = api.get(workspace_allowance(workspace), headers=AUTH_HEADERS)
    assert response.status_code == 200, response.text
    return response.json()


def read_default(api: TestClient) -> dict[str, Any]:
    """`GET /accounting/allowance/default`."""
    response = api.get(DEFAULT_ALLOWANCE, headers=AUTH_HEADERS)
    assert response.status_code == 200, response.text
    return response.json()


def same_allowance(left: object, right: object) -> bool:
    """Whether two JSON allowances are the same amount, or both null (unlimited)."""
    if left is None or right is None:
        return left is None and right is None
    return as_decimal(left) == as_decimal(right)


def assert_reports(body: dict[str, Any], allowance: Decimal | None, source: str) -> None:
    """`body` is a `{allowance, source}` reporting `allowance` (`None` for unlimited) from `source`."""
    assert set(body) == {"allowance", "source"}, body
    assert body["source"] == source, body
    if allowance is None:
        assert body["allowance"] is None, body
    else:
        assert as_decimal(body["allowance"]) == allowance, body


def assert_same_state(written_body: dict[str, Any], read_body: dict[str, Any]) -> None:
    """A write's response is the new state in the shape of the `GET` that follows it."""
    assert set(written_body) == set(read_body), (written_body, read_body)
    for key, value in read_body.items():
        if key == "allowance":
            assert same_allowance(written_body[key], value), (written_body, read_body)
        else:
            assert written_body[key] == value, (written_body, read_body)


def with_sub(token: dict[str, Any]) -> dict[str, Any]:
    """`token` with a `sub`, so a refusal cannot be put down to a missing one (A13)."""
    return token | {"sub": str(uuid4())}


def line_with(output: str, reason: str) -> str:
    """The one line of `billing-admin allowance` output that shows the change with `reason`."""
    lines = [line for line in output.splitlines() if reason in line]
    assert len(lines) == 1, f"expected exactly one line with {reason!r}:\n{output}"
    return lines[0]


@pytest.fixture
def history(billing_admin_cli: Callable[..., Result]) -> Callable[[str | None], str]:
    """The output of `billing-admin allowance WORKSPACE`, or of `--default` when given `None`.

    The history read. Equal output before and after a write means the write recorded nothing.
    """

    def _history(workspace: str | None) -> str:
        result = (
            billing_admin_cli("allowance", workspace) if workspace else billing_admin_cli("allowance", "--default")
        )
        succeeded(result)
        return result.output

    return _history


@pytest.fixture
def set_default(api: TestClient, billing_admin_cli: Callable[..., Result]) -> Callable[[str, str, str], None]:
    """Change the default allowance over `http` or with the `cli`, as a hub_admin."""

    def _set_default(via: str, amount: str, reason: str) -> None:
        if via == "http":
            written(put_default(api, amount, reason))
        else:
            succeeded(billing_admin_cli("set-allowance", "--default", amount, "--reason", reason))

    return _set_default


WRITERS = [pytest.param("http", id="over-http"), pytest.param("cli", id="with-the-cli")]


# A10


def test_a10_billing_admin_allowance_lists_every_set_and_removal_newest_first(
    api: TestClient,
    billing_admin_cli: Callable[..., Result],
) -> None:
    """A10. `billing-admin allowance` lists every set and removal for the workspace, including
    the ones a later change replaced, newest first, each with its actor, time and reason.

    The changes are made by both writers, so that the actor of each kind shows: an HTTP write
    records the token's `sub`, a CLI write the `--by` UUID or no actor at all (A13). How the time
    is printed is not fixed by the plan and is not checked.
    """
    workspace = "workspace1"
    changes: list[tuple[str, str | None]] = []

    written(put_override(api, workspace, "250", "a10-first-over-http"))
    changes.append(("a10-first-over-http", HUB_ADMIN_SUB))

    succeeded(billing_admin_cli("set-allowance", workspace, "50", "--reason", "a10-second-by", "--by", CLI_ACTOR))
    changes.append(("a10-second-by", CLI_ACTOR))

    written(delete_override(api, workspace, "a10-removed-over-http"))
    changes.append(("a10-removed-over-http", HUB_ADMIN_SUB))

    succeeded(billing_admin_cli("set-allowance", workspace, "unlimited", "--reason", "a10-unlimited-nobody"))
    changes.append(("a10-unlimited-nobody", None))

    succeeded(billing_admin_cli("clear-allowance", workspace, "--reason", "a10-cleared-by", "--by", CLI_ACTOR))
    changes.append(("a10-cleared-by", CLI_ACTOR))

    result = billing_admin_cli("allowance", workspace)

    assert result.exit_code == 0, result.output
    positions = [result.output.find(reason) for reason, _actor in changes]
    assert all(position >= 0 for position in positions), result.output
    assert positions == sorted(positions, reverse=True), "changes are not listed newest first"
    for reason, actor in changes:
        line = line_with(result.output, reason)
        if actor is None:
            assert UUID_PATTERN.findall(line) == [], f"a change with no actor shows one: {line!r}"
        else:
            assert actor in line, f"the change does not show its actor {actor}: {line!r}"


def test_a10_billing_admin_allowance_default_lists_every_change_to_the_default_newest_first(
    api: TestClient,
    billing_admin_cli: Callable[..., Result],
) -> None:
    """A10, for `--default`. Every change to the default is listed, newest first, with its actor
    and reason, and the effective default is the latest."""
    changes: list[tuple[str, str | None]] = []

    written(put_default(api, "150", "a10-default-over-http"))
    changes.append(("a10-default-over-http", HUB_ADMIN_SUB))

    succeeded(billing_admin_cli("set-allowance", "--default", "75", "--reason", "a10-default-by", "--by", CLI_ACTOR))
    changes.append(("a10-default-by", CLI_ACTOR))

    succeeded(billing_admin_cli("set-allowance", "--default", "60", "--reason", "a10-default-nobody"))
    changes.append(("a10-default-nobody", None))

    result = billing_admin_cli("allowance", "--default")

    assert result.exit_code == 0, result.output
    assert mentions_amount(result.output, Decimal(60)), result.output
    positions = [result.output.find(reason) for reason, _actor in changes]
    assert all(position >= 0 for position in positions), result.output
    assert positions == sorted(positions, reverse=True), "changes are not listed newest first"
    for reason, actor in changes:
        line = line_with(result.output, reason)
        if actor is None:
            assert UUID_PATTERN.findall(line) == [], f"a change with no actor shows one: {line!r}"
        else:
            assert actor in line, f"the change does not show its actor {actor}: {line!r}"


# A2


@pytest.mark.parametrize(
    "amount",
    [
        pytest.param("250", id="above-the-default"),
        pytest.param("0", id="zero"),
        pytest.param("1203.000000417", id="unrounded"),
    ],
)
def test_a2_an_override_set_over_http_is_reported_with_source_override(api: TestClient, amount: str) -> None:
    """A2. After a `hub_admin` sets an override, the workspace reports that value with `source:
    override`. The `PUT` returns the new `{allowance, source}`, as the `GET` does."""
    body = written(put_override(api, "workspace1", amount, "a2"))

    read = read_allowance(api, "workspace1")
    assert_reports(read, Decimal(amount), "override")
    assert_same_state(body, read)


def test_a2_an_override_set_with_set_allowance_is_reported_with_source_override(
    api: TestClient,
    billing_admin_cli: Callable[..., Result],
) -> None:
    """A2, through `billing-admin set-allowance WORKSPACE AMOUNT --reason`."""
    succeeded(billing_admin_cli("set-allowance", "workspace1", "250", "--reason", "a2-cli"))

    assert_reports(read_allowance(api, "workspace1"), Decimal(250), "override")


def test_a2_a_later_override_replaces_an_earlier_one(api: TestClient) -> None:
    """A2. The workspace reports the value of the override set last."""
    written(put_override(api, "workspace1", "250", "a2-first"))
    written(put_override(api, "workspace1", "40", "a2-second"))

    assert_reports(read_allowance(api, "workspace1"), Decimal(40), "override")


# A3


@pytest.mark.parametrize("default_writer", WRITERS)
@pytest.mark.parametrize("remover", WRITERS)
def test_a3_after_the_override_is_removed_the_workspace_follows_the_default(
    api: TestClient,
    billing_admin_cli: Callable[..., Result],
    set_default: Callable[[str, str, str], None],
    remover: str,
    default_writer: str,
) -> None:
    """A3. After the override is removed, the workspace reports the default with `source:
    default`. A later change to the default reaches it.

    The `DELETE` returns the workspace's `{allowance, source}` after the removal.
    """
    written(put_override(api, "workspace1", "250", "a3-set"))

    if remover == "http":
        body = written(delete_override(api, "workspace1", "a3-removed"))
        assert_same_state(body, read_allowance(api, "workspace1"))
    else:
        succeeded(billing_admin_cli("clear-allowance", "workspace1", "--reason", "a3-removed"))

    assert_reports(read_allowance(api, "workspace1"), SEEDED_DEFAULT, "default")

    set_default(default_writer, "150", "a3-default")

    assert_reports(read_allowance(api, "workspace1"), Decimal(150), "default")


# A4


@pytest.mark.parametrize("default_writer", WRITERS)
def test_a4_an_override_equal_to_the_default_is_an_override_and_does_not_follow_the_default(
    api: TestClient,
    set_default: Callable[[str, str, str], None],
    default_writer: str,
) -> None:
    """A4. An override equal to the current default still reports `source: override`, and a
    later change to the default does not reach it."""
    assert as_decimal(read_default(api)["allowance"]) == SEEDED_DEFAULT
    written(put_override(api, "workspace1", str(SEEDED_DEFAULT), "a4-same-as-default"))

    assert_reports(read_allowance(api, "workspace1"), SEEDED_DEFAULT, "override")

    set_default(default_writer, "150", "a4-default")

    assert_reports(read_allowance(api, "workspace1"), SEEDED_DEFAULT, "override")


# A5


NEGATIVE_AMOUNTS = [pytest.param("-1", id="minus-one"), pytest.param("-0.000001", id="just-below-zero")]


@pytest.mark.parametrize("amount", NEGATIVE_AMOUNTS)
def test_a5_a_negative_override_is_a_422_and_nothing_is_recorded(
    api: TestClient,
    history: Callable[[str | None], str],
    amount: str,
) -> None:
    """A5. A negative allowance is a 422 on any write, and nothing is recorded. The override."""
    before = history("workspace1")

    response = put_override(api, "workspace1", amount, "a5")

    assert response.status_code == 422, response.text
    assert history("workspace1") == before
    assert_reports(read_allowance(api, "workspace1"), SEEDED_DEFAULT, "default")


@pytest.mark.parametrize("amount", NEGATIVE_AMOUNTS)
def test_a5_a_negative_default_is_a_422_and_nothing_is_recorded(
    api: TestClient,
    history: Callable[[str | None], str],
    amount: str,
) -> None:
    """A5. A negative allowance is a 422 on any write, and nothing is recorded. The default."""
    before = history(None)

    response = put_default(api, amount, "a5")

    assert response.status_code == 422, response.text
    assert history(None) == before
    assert as_decimal(read_default(api)["allowance"]) == SEEDED_DEFAULT


# A6


@pytest.mark.parametrize(
    "reason",
    [pytest.param(None, id="without-a-reason"), pytest.param("", id="with-an-empty-reason")],
)
@pytest.mark.parametrize("write", ["set-override", "remove-override", "set-default"])
def test_a6_a_write_without_a_reason_is_a_422_and_nothing_is_recorded(
    api: TestClient,
    history: Callable[[str | None], str],
    write: str,
    reason: str | None,
) -> None:
    """A6. A write without a `reason`, or with an empty one, is a 422, and nothing is recorded.

    The workspace has an override first, so that the removal has something to remove and cannot
    be refused for having nothing to do (A14).
    """
    written(put_override(api, "workspace1", "250", "a6-existing"))
    target = None if write == "set-default" else "workspace1"
    before = history(target)
    given = {} if reason is None else {"reason": reason}

    if write == "set-override":
        response = api.put(workspace_allowance("workspace1"), json={"allowance": "50", **given}, headers=AUTH_HEADERS)
    elif write == "remove-override":
        response = api.delete(workspace_allowance("workspace1"), params=given, headers=AUTH_HEADERS)
    else:
        response = api.put(DEFAULT_ALLOWANCE, json={"allowance": "50", **given}, headers=AUTH_HEADERS)

    assert response.status_code == 422, response.text
    assert history(target) == before


# A7, write half


@pytest.mark.parametrize("method", ["PUT", "DELETE"])
@pytest.mark.parametrize(
    ("token", "workspace"),
    [
        pytest.param(TOKEN_OWNER, "workspace2", id="the-workspace-owner"),
        pytest.param(TOKEN_ADMIN, "workspace1", id="a-workspace-admin"),
        pytest.param(TOKEN_MEMBER, "workspace1", id="a-plain-member"),
        pytest.param(TOKEN_STRANGER, "workspace1", id="a-user-of-no-workspace"),
        pytest.param(TOKEN_MEMBER, "workspace2", id="a-member-of-another-workspace"),
    ],
)
def test_a7_only_a_hub_admin_can_set_or_remove_an_override(
    api: TestClient,
    claims: Callable[[dict[str, Any]], None],
    history: Callable[[str | None], str],
    token: dict[str, Any],
    workspace: str,
    method: str,
) -> None:
    """A7. A workspace owner, a workspace admin or a plain member who tries to set or remove an
    allowance is refused. A non-member is refused. Refused is 401.

    Each token carries a `sub`, so the refusal is for the role and not for a missing actor (A13).
    The workspace has an override first, set by a hub_admin, so that a removal has something to
    remove and cannot be refused for having nothing to do (A14).
    """
    written(put_override(api, workspace, "250", "a7-existing"))
    before = history(workspace)
    claims(with_sub(token))

    if method == "PUT":
        response = put_override(api, workspace, "50", "a7-attempt")
    else:
        response = delete_override(api, workspace, "a7-attempt")

    assert response.status_code == 401, response.text
    assert history(workspace) == before


# A8, write half


@pytest.mark.parametrize(
    "token",
    [
        pytest.param(TOKEN_MEMBER, id="a-member"),
        pytest.param(TOKEN_OWNER, id="a-workspace-owner"),
        pytest.param(TOKEN_ADMIN, id="a-workspace-admin"),
        pytest.param(TOKEN_STRANGER, id="a-user-of-no-workspace"),
        pytest.param(TOKEN_NO_REALM_ACCESS, id="a-token-with-no-roles"),
    ],
)
def test_a8_only_a_hub_admin_can_set_the_default(
    api: TestClient,
    claims: Callable[[dict[str, Any]], None],
    history: Callable[[str | None], str],
    token: dict[str, Any],
) -> None:
    """A8. Only a `hub_admin` can set the default. Anyone else is refused, with 401, and nothing
    is recorded. Each token carries a `sub`, so the refusal is for the role (A13)."""
    before = history(None)
    claims(with_sub(token))

    response = put_default(api, "150", "a8-attempt")

    assert response.status_code == 401, response.text
    assert history(None) == before
    assert as_decimal(read_default(api)["allowance"]) == SEEDED_DEFAULT


def test_a8_a_hub_admin_sets_the_default_and_any_valid_token_reads_it(
    api: TestClient,
    claims: Callable[[dict[str, Any]], None],
) -> None:
    """A8. A `hub_admin` can set the default. The `PUT` returns the new `{allowance}`, as the
    `GET` does, and any valid token then reads the new value."""
    body = written(put_default(api, "150", "a8-set"))

    assert set(body) == {"allowance"}, body
    assert as_decimal(body["allowance"]) == Decimal(150)

    claims(with_sub(TOKEN_STRANGER))
    assert as_decimal(read_default(api)["allowance"]) == Decimal(150)


# A11


@pytest.mark.parametrize("default_writer", WRITERS)
@pytest.mark.parametrize("writer", WRITERS)
def test_a11_an_unlimited_override_reports_null_and_does_not_follow_the_default(
    api: TestClient,
    billing_admin_cli: Callable[..., Result],
    set_default: Callable[[str, str, str], None],
    writer: str,
    default_writer: str,
) -> None:
    """A11. A `hub_admin` can set an override to unlimited: `allowance: null` over HTTP, or
    `unlimited` with the CLI. The workspace then reports `allowance: null` with `source:
    override`, and a later change to the default does not reach it."""
    if writer == "http":
        body = written(put_override(api, "workspace1", None, "a11-unlimited"))
        assert_reports(body, None, "override")
    else:
        succeeded(billing_admin_cli("set-allowance", "workspace1", "unlimited", "--reason", "a11-unlimited"))

    assert_reports(read_allowance(api, "workspace1"), None, "override")

    set_default(default_writer, "150", "a11-default")

    assert_reports(read_allowance(api, "workspace1"), None, "override")


# A12


def test_a12_an_unlimited_default_over_http_is_a_422_and_nothing_is_recorded(
    api: TestClient,
    history: Callable[[str | None], str],
) -> None:
    """A12. An unlimited default is a 422 on the HTTP write, and nothing is recorded."""
    before = history(None)

    response = put_default(api, None, "a12")

    assert response.status_code == 422, response.text
    assert history(None) == before
    assert as_decimal(read_default(api)["allowance"]) == SEEDED_DEFAULT


def test_a12_an_unlimited_default_with_the_cli_is_an_error_and_nothing_is_recorded(
    api: TestClient,
    billing_admin_cli: Callable[..., Result],
    history: Callable[[str | None], str],
) -> None:
    """A12. An unlimited default is an error from the CLI, and nothing is recorded. An error is a
    nonzero exit; the plan fixes neither the code nor the message.

    The same command first sets a finite default, so that the error cannot come from the command
    or `--default` not existing.
    """
    succeeded(billing_admin_cli("set-allowance", "--default", "150", "--reason", "a12-finite"))
    before = history(None)

    result = billing_admin_cli("set-allowance", "--default", "unlimited", "--reason", "a12")

    assert result.exit_code != 0, result.output
    assert history(None) == before
    assert as_decimal(read_default(api)["allowance"]) == Decimal(150)


# A13


HTTP_WRITES = ["set-override", "remove-override", "set-default"]


def http_write(api: TestClient, write: str, reason: str) -> HttpResponse:
    """Make one of the HTTP allowance writes on workspace1, or on the default."""
    if write == "set-override":
        return put_override(api, "workspace1", "250", reason)
    if write == "remove-override":
        return delete_override(api, "workspace1", reason)
    return put_default(api, "150", reason)


@pytest.mark.parametrize("write", HTTP_WRITES)
def test_a13_an_http_write_records_the_tokens_sub_as_its_actor(
    api: TestClient,
    billing_admin_cli: Callable[..., Result],
    history: Callable[[str | None], str],
    write: str,
) -> None:
    """A13. An allowance change made over HTTP records the token's `sub` as its actor, as
    `billing-admin allowance` shows.

    For the removal, the override it removes is set first with the CLI, which records no actor,
    so the only UUID the removal can show is the token's.
    """
    if write == "remove-override":
        succeeded(billing_admin_cli("set-allowance", "workspace1", "250", "--reason", "a13-existing"))

    written(http_write(api, write, "a13-over-http"))

    line = line_with(history(None if write == "set-default" else "workspace1"), "a13-over-http")
    assert HUB_ADMIN_SUB in line, line


@pytest.mark.parametrize(
    "token",
    [
        pytest.param(TOKEN_HUB_ADMIN, id="no-sub"),
        pytest.param(TOKEN_HUB_ADMIN | {"sub": "not-a-uuid"}, id="a-sub-that-is-not-a-uuid"),
        pytest.param(TOKEN_HUB_ADMIN | {"sub": ""}, id="an-empty-sub"),
    ],
)
@pytest.mark.parametrize("write", HTTP_WRITES)
def test_a13_an_http_write_with_no_uuid_sub_is_refused_and_nothing_is_recorded(
    api: TestClient,
    billing_admin_cli: Callable[..., Result],
    claims: Callable[[dict[str, Any]], None],
    history: Callable[[str | None], str],
    write: str,
    token: dict[str, Any],
) -> None:
    """A13. A token whose `sub` is missing or is not a UUID is refused, with 401, and nothing is
    recorded. The token is a hub_admin's, so the `sub` is the only thing wrong with it."""
    if write == "remove-override":
        succeeded(billing_admin_cli("set-allowance", "workspace1", "250", "--reason", "a13-existing"))
    target = None if write == "set-default" else "workspace1"
    before = history(target)
    claims(token)

    response = http_write(api, write, "a13-refused")

    assert response.status_code == 401, response.text
    assert history(target) == before


CLI_WRITES = {
    "set-allowance": ("set-allowance", "workspace1", "250"),
    "clear-allowance": ("clear-allowance", "workspace1"),
    "set-allowance-default": ("set-allowance", "--default", "150"),
}


@pytest.mark.parametrize("by", [pytest.param(True, id="with-by"), pytest.param(False, id="without-by")])
@pytest.mark.parametrize("command", list(CLI_WRITES))
def test_a13_a_cli_write_records_the_by_uuid_or_no_actor(
    billing_admin_cli: Callable[..., Result],
    history: Callable[[str | None], str],
    command: str,
    by: bool,
) -> None:
    """A13. A change made with the CLI records the `--by` UUID as its actor, or no actor without
    `--by`.

    For `clear-allowance`, the override it removes is set first without `--by`, so the only UUID
    the history can show is the removal's own.
    """
    if command == "clear-allowance":
        succeeded(billing_admin_cli("set-allowance", "workspace1", "250", "--reason", "a13-existing"))
    actor = ("--by", CLI_ACTOR) if by else ()

    succeeded(billing_admin_cli(*CLI_WRITES[command], "--reason", "a13-with-the-cli", *actor))

    line = line_with(history(None if command == "set-allowance-default" else "workspace1"), "a13-with-the-cli")
    if by:
        assert CLI_ACTOR in line, line
    else:
        assert UUID_PATTERN.findall(line) == [], f"a change with no actor shows one: {line!r}"


# A14


@pytest.mark.parametrize(
    "had_one",
    [pytest.param(False, id="never-had-an-override"), pytest.param(True, id="override-already-removed")],
)
def test_a14_removing_an_override_that_does_not_exist_over_http_is_a_404_and_nothing_is_recorded(
    api: TestClient,
    history: Callable[[str | None], str],
    had_one: bool,
) -> None:
    """A14. Removing the override of a workspace that has none is a 404 over HTTP, and nothing is
    recorded."""
    if had_one:
        written(put_override(api, "workspace1", "250", "a14-set"))
        written(delete_override(api, "workspace1", "a14-removed"))
    before = history("workspace1")

    response = delete_override(api, "workspace1", "a14-attempt")

    assert response.status_code == 404, response.text
    assert history("workspace1") == before
    assert_reports(read_allowance(api, "workspace1"), SEEDED_DEFAULT, "default")


@pytest.mark.parametrize(
    "had_one",
    [pytest.param(False, id="never-had-an-override"), pytest.param(True, id="override-already-removed")],
)
def test_a14_clear_allowance_on_a_workspace_with_no_override_is_an_error_and_nothing_is_recorded(
    api: TestClient,
    billing_admin_cli: Callable[..., Result],
    history: Callable[[str | None], str],
    had_one: bool,
) -> None:
    """A14. Removing the override of a workspace that has none is an error from the CLI, and
    nothing is recorded. An error is a nonzero exit; the plan fixes neither the code nor the
    message.

    `clear-allowance` first removes an override successfully, from workspace1 itself or from
    another workspace, so that the error cannot come from the command not existing.
    """
    first = "workspace1" if had_one else "workspace2"
    succeeded(billing_admin_cli("set-allowance", first, "250", "--reason", "a14-set"))
    succeeded(billing_admin_cli("clear-allowance", first, "--reason", "a14-removed"))
    before = history("workspace1")

    result = billing_admin_cli("clear-allowance", "workspace1", "--reason", "a14-attempt")

    assert result.exit_code != 0, result.output
    assert history("workspace1") == before
    assert_reports(read_allowance(api, "workspace1"), SEEDED_DEFAULT, "default")
