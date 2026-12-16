"""Acceptance tests for T16 stage 5: reads for the pages.

From docs/plans/credit-status-transitions.md, criteria R1-R4. The balance response,
`GET /workspaces/{workspace}/accounting/balance`, and every row of `GET /accounting/workspaces`
carry four more fields: `allowance`, `allowance_source`, `status` and `status_since`.

**How state is set up.** Only through the writers the plan names, as in
tests/integration/test_credit_status.py, whose plain helpers this module reuses. A debit is a
billing event consumed by the ingester, a credit is `billing-admin grant`, and an override is
set or removed over HTTP as a hub_admin whose token carries a `sub` (A13). The pricing policy
rates the test SKU at 1 credit per unit, so an event of quantity N debits exactly N credits.
Unless a test sets one, every workspace has the default allowance of 100 that the migration
seeds (A9).

**How a transition is observed.** Through `credit_status_transitions(session, workspace)` in
`accounting_service.models`, read in a fresh session. `status_since` is compared with the
transition's `at` as an instant, by parsing it, not as a string.

**How an allowance is compared.** As an amount, or both null for unlimited, as
tests/integration/test_allowance.py does: R1 says the values are equal, not that they are
spelled alike.
"""

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import datetime
from typing import Any

import pytest
from click.testing import Result
from fastapi.testclient import TestClient
from sqlalchemy import Connection, event
from sqlalchemy.orm import Session, sessionmaker

from accounting_service import db, models
from tests.conftest import TOKEN_HUB_ADMIN_WITH_SUB
from tests.integration.test_allowance import same_allowance
from tests.integration.test_credit_status import (
    AUTH_HEADERS,
    IN_ALLOWANCE,
    IN_CREDIT,
    OVERDRAWN,
    REASON,
    a_usage_message,
    assert_written,
    cli_runner_on,
    consume,
    grant_with,
    load_policy,
)

THE_FOUR_FIELDS = ("allowance", "allowance_source", "status", "status_since")


# Reads


def read_balance(api: TestClient, workspace: str) -> dict[str, Any]:
    """`GET /workspaces/{workspace}/accounting/balance`."""
    response = api.get(f"/workspaces/{workspace}/accounting/balance", headers=AUTH_HEADERS)
    assert response.status_code == 200, response.text
    return response.json()


def read_allowance(api: TestClient, workspace: str) -> dict[str, Any]:
    """`GET /workspaces/{workspace}/accounting/allowance`."""
    response = api.get(f"/workspaces/{workspace}/accounting/allowance", headers=AUTH_HEADERS)
    assert response.status_code == 200, response.text
    return response.json()


def read_estate(api: TestClient) -> dict[str, dict[str, Any]]:
    """`GET /accounting/workspaces`, keyed by workspace name."""
    response = api.get("/accounting/workspaces", headers=AUTH_HEADERS)
    assert response.status_code == 200, response.text
    return {row["workspace"]: row for row in response.json()}


def instant(value: object) -> datetime | None:
    """A JSON timestamp as a datetime, or `None` for null. A naive one fails: it names no instant."""
    if value is None:
        return None
    assert isinstance(value, str), value
    parsed = datetime.fromisoformat(value)
    assert parsed.tzinfo is not None, f"{value!r} has no offset"
    return parsed


def assert_same_four_fields(row: dict[str, Any], balance: dict[str, Any]) -> None:
    """`row` carries the same allowance, allowance source, status and status since as `balance`."""
    for field in THE_FOUR_FIELDS:
        assert field in row, f"{field} missing from {row}"
        assert field in balance, f"{field} missing from {balance}"

    assert same_allowance(row["allowance"], balance["allowance"]), (row, balance)
    assert row["allowance_source"] == balance["allowance_source"], (row, balance)
    assert row["status"] == balance["status"], (row, balance)
    assert instant(row["status_since"]) == instant(balance["status_since"]), (row, balance)


@contextmanager
def counting_statements() -> Iterator[list[str]]:
    """Record every SQL statement issued inside the block, whatever its kind.

    Every statement rather than SELECTs alone, as `counting_selects` in conftest.py records, so
    that a per-workspace query written as a CTE (`WITH ...`) or a function call is counted too.
    The test's connection comes from `db.get_engine()`, so the API's statements pass through it.
    """
    recorded: list[str] = []

    def before(
        _conn: object,
        _cursor: object,
        statement: str,
        _params: object,
        _context: object,
        _executemany: object,
    ) -> None:
        recorded.append(statement)

    engine = db.get_engine()
    event.listen(engine, "before_cursor_execute", before)
    try:
        yield recorded
    finally:
        event.remove(engine, "before_cursor_execute", before)


# Fixtures and writers


@pytest.fixture
def api(client: TestClient, authenticate_as: Callable[[dict[str, Any]], None]) -> TestClient:
    """The API as a hub_admin whose token has a `sub`, which an allowance write records (A13)."""
    authenticate_as(TOKEN_HUB_ADMIN_WITH_SUB)
    return client


@pytest.fixture
def ingest(db_session: Session, db_session_factory: sessionmaker[Session]) -> Callable[[str, int], None]:
    """Debit `credits` from a workspace by the ingester consuming one billing event."""
    load_policy(db_session)

    def _ingest(workspace: str, credits: int) -> None:
        failures = consume(db_session_factory, a_usage_message(workspace, credits))
        assert not failures.any_permanent()
        assert not failures.any_temporary()

    return _ingest


@pytest.fixture
def grant(db_connection: Connection, monkeypatch: pytest.MonkeyPatch) -> Callable[[str, int], None]:
    """Credit a workspace with `billing-admin grant`, inside the test's transaction."""
    cli: Callable[..., Result] = cli_runner_on(db_connection, monkeypatch)
    return lambda workspace, credits: grant_with(cli, workspace, credits)


@pytest.fixture
def set_override(api: TestClient) -> Callable[[str, str | None], None]:
    """Set a workspace's override over HTTP. An amount of `None` is unlimited."""

    def _set_override(workspace: str, amount: str | None) -> None:
        assert_written(
            api.put(
                f"/workspaces/{workspace}/accounting/allowance",
                json={"allowance": amount, "reason": REASON},
                headers=AUTH_HEADERS,
            )
        )

    return _set_override


@pytest.fixture
def clear_override(api: TestClient) -> Callable[[str], None]:
    """Remove a workspace's override over HTTP."""

    def _clear_override(workspace: str) -> None:
        assert_written(
            api.delete(
                f"/workspaces/{workspace}/accounting/allowance", params={"reason": REASON}, headers=AUTH_HEADERS
            )
        )

    return _clear_override


@pytest.fixture
def recorded(db_session_factory: sessionmaker[Session]) -> Callable[[str], list[Any]]:
    """The workspace's recorded transitions, oldest first, read in a fresh session."""

    def _recorded(workspace: str) -> list[Any]:
        with db_session_factory() as session:
            return list(models.credit_status_transitions(session, workspace))

    return _recorded


# R1


def assert_balance_reports_the_allowance(api: TestClient, workspace: str) -> dict[str, Any]:
    """R1 for one workspace. Returns the allowance read, for the caller's own checks."""
    balance = read_balance(api, workspace)
    allowance = read_allowance(api, workspace)

    assert "allowance" in balance, balance
    assert "allowance_source" in balance, balance
    assert same_allowance(balance["allowance"], allowance["allowance"]), (balance, allowance)
    assert balance["allowance_source"] == allowance["source"], (balance, allowance)

    return allowance


def test_r1_a_workspace_with_the_default_reports_it_on_the_balance(api: TestClient) -> None:
    """R1. The balance response carries `allowance` and `allowance_source`, equal to what the
    allowance read returns for the same workspace: here, the default."""
    allowance = assert_balance_reports_the_allowance(api, "r1-default")

    assert allowance["source"] == "default"


def test_r1_a_set_override_is_reported_on_the_balance(
    api: TestClient, set_override: Callable[[str, str | None], None]
) -> None:
    """R1, with an override set."""
    set_override("r1-override", "250")

    allowance = assert_balance_reports_the_allowance(api, "r1-override")

    assert allowance["source"] == "override"


def test_r1_an_unlimited_override_is_null_on_the_balance(
    api: TestClient, set_override: Callable[[str, str | None], None]
) -> None:
    """R1, with `allowance: null` when unlimited."""
    set_override("r1-unlimited", None)

    allowance = assert_balance_reports_the_allowance(api, "r1-unlimited")

    assert allowance == {"allowance": None, "source": "override"}
    assert read_balance(api, "r1-unlimited")["allowance"] is None


def test_r1_a_removed_override_reports_the_default_on_the_balance(
    api: TestClient,
    set_override: Callable[[str, str | None], None],
    clear_override: Callable[[str], None],
) -> None:
    """R1, after the override is removed."""
    set_override("r1-removed", "250")
    clear_override("r1-removed")

    allowance = assert_balance_reports_the_allowance(api, "r1-removed")

    assert allowance["source"] == "default"


# R2 and R3


def test_r2_r3_a_workspace_with_no_transition_is_in_credit_since_null(
    api: TestClient, grant: Callable[[str, int], None], recorded: Callable[[str], list[Any]]
) -> None:
    """R2. `in_credit` if the workspace has no transition. R3. `status_since` is `null` if it has none."""
    grant("r2-none", 10)
    assert recorded("r2-none") == []

    balance = read_balance(api, "r2-none")

    assert balance["status"] == IN_CREDIT
    assert "status_since" in balance, balance
    assert balance["status_since"] is None


def test_r2_r3_an_untouched_workspace_is_in_credit_since_null(api: TestClient) -> None:
    """R2 and R3 for a workspace the service has never seen, which reports a balance of 0."""
    balance = read_balance(api, "r2-untouched")

    assert balance["status"] == IN_CREDIT
    assert "status_since" in balance, balance
    assert balance["status_since"] is None


def test_r2_r3_after_one_transition_the_balance_reports_it(
    api: TestClient, ingest: Callable[[str, int], None], recorded: Callable[[str], list[Any]]
) -> None:
    """R2. The status of the workspace's latest transition. R3. `status_since` is its `at`."""
    ingest("r2-one", 40)
    (transition,) = recorded("r2-one")
    assert transition.status == IN_ALLOWANCE

    balance = read_balance(api, "r2-one")

    assert balance["status"] == IN_ALLOWANCE
    assert instant(balance["status_since"]) == transition.at


def test_r2_r3_after_several_transitions_the_latest_wins(
    api: TestClient,
    ingest: Callable[[str, int], None],
    grant: Callable[[str, int], None],
    recorded: Callable[[str], list[Any]],
) -> None:
    """R2 and R3 after several transitions. The latest returns to a status an earlier one also
    entered, so `status_since` must be the latest `at`, not the first time it entered it."""
    ingest("r2-several", 40)  # -40: in allowance
    ingest("r2-several", 70)  # -110: overdrawn
    grant("r2-several", 20)  # -90: in allowance again

    first, second, latest = recorded("r2-several")
    assert [first.status, second.status, latest.status] == [IN_ALLOWANCE, OVERDRAWN, IN_ALLOWANCE]
    assert latest.at != first.at

    balance = read_balance(api, "r2-several")

    assert balance["status"] == IN_ALLOWANCE
    assert instant(balance["status_since"]) == latest.at


def test_r2_r3_a_workspace_back_in_credit_reports_when_it_came_back(
    api: TestClient,
    ingest: Callable[[str, int], None],
    grant: Callable[[str, int], None],
    recorded: Callable[[str], list[Any]],
) -> None:
    """R2 and R3: back in credit by a transition is `in_credit` with that transition's `at`, not
    null. Null is for a workspace that has never had one."""
    ingest("r2-back", 40)
    grant("r2-back", 40)

    _, latest = recorded("r2-back")
    assert latest.status == IN_CREDIT

    balance = read_balance(api, "r2-back")

    assert balance["status"] == IN_CREDIT
    assert instant(balance["status_since"]) == latest.at


# R4


def test_r4_every_row_carries_the_same_four_fields_as_the_balance(
    api: TestClient,
    ingest: Callable[[str, int], None],
    grant: Callable[[str, int], None],
    set_override: Callable[[str, str | None], None],
    clear_override: Callable[[str], None],
) -> None:
    """R4. Every row of `GET /accounting/workspaces` carries the four fields with the same values
    as the balance response for that workspace, across workspaces in every status, with and
    without a transition, and with each kind of allowance."""
    grant("r4-never-moved", 10)  # in credit, no transition, default

    ingest("r4-in-allowance", 40)  # in allowance, default

    ingest("r4-overdrawn", 150)  # in credit straight to overdrawn, default

    ingest("r4-back", 40)
    grant("r4-back", 100)  # in credit again, with a transition

    set_override("r4-override", "250")
    ingest("r4-override", 300)  # overdrawn past an override

    set_override("r4-unlimited", None)
    ingest("r4-unlimited", 500)  # in allowance, unlimited

    set_override("r4-removed", "5")
    clear_override("r4-removed")
    grant("r4-removed", 1)  # default again, after an override

    workspaces = [
        "r4-never-moved",
        "r4-in-allowance",
        "r4-overdrawn",
        "r4-back",
        "r4-override",
        "r4-unlimited",
        "r4-removed",
    ]

    rows = read_estate(api)

    assert set(workspaces) <= set(rows), sorted(rows)
    for workspace in workspaces:
        assert_same_four_fields(rows[workspace], read_balance(api, workspace))

    # The mix is what it claims to be, so the comparison above covered every case.
    mine = [rows[workspace] for workspace in workspaces]
    assert {row["status"] for row in mine} == {IN_CREDIT, IN_ALLOWANCE, OVERDRAWN}
    assert {row["allowance_source"] for row in mine} == {"default", "override"}
    assert any(row["allowance"] is None for row in mine)
    assert any(row["status_since"] is None for row in mine)
    assert any(row["status"] == IN_CREDIT and row["status_since"] is not None for row in mine)


def test_r4_the_statement_count_does_not_grow_with_the_estate(
    api: TestClient,
    ingest: Callable[[str, int], None],
    set_override: Callable[[str, str | None], None],
) -> None:
    """R4. The list is still one query for the estate, not one per workspace.

    Compared rather than counted, as the existing T23 cost test is, so the fixed cost of the
    request can change. Every workspace has a transition and most have an override, so a lookup
    per row of either would show. The rows are checked too, so this cannot pass on a list that
    leaves the fields out.
    """

    expected: dict[str, tuple[str, str]] = {}

    def add(batch: int, workspaces: int) -> None:
        for number in range(workspaces):
            workspace = f"r4-cost-{batch}-{number}"
            if number % 3 == 0:
                set_override(workspace, "10")
                ingest(workspace, 50)
                expected[workspace] = (OVERDRAWN, "override")
            elif number % 3 == 1:
                ingest(workspace, 50)
                expected[workspace] = (IN_ALLOWANCE, "default")
            else:
                set_override(workspace, None)
                ingest(workspace, 500)
                expected[workspace] = (IN_ALLOWANCE, "override")

    def statements_for_the_list() -> int:
        with counting_statements() as statements:
            rows = read_estate(api)

        assert {workspace: (row["status"], row["allowance_source"]) for workspace, row in rows.items()} == expected
        assert all(row["status_since"] is not None for row in rows.values())

        return len(statements)

    add(batch=0, workspaces=3)
    few = statements_for_the_list()

    add(batch=1, workspaces=9)
    many = statements_for_the_list()

    assert many == few, f"the list issued {few} statements for 3 workspaces and {many} for 12"
