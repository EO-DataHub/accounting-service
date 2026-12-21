"""The grant endpoint's validation and authorisation, with no database.

Every request here is refused before the endpoint runs, so the session it is handed is a
placeholder: a request that got as far as using it would fail the test with a 500 rather than
reach PostgreSQL. Recording, idempotency and credit status are in
tests/integration/test_grants.py.
"""

from collections.abc import Callable, Iterator
from typing import Any
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from accounting_service.app.app import app
from accounting_service.app.authz import decode_jwt_token
from accounting_service.db import get_session
from tests.conftest import TOKEN_ADMIN, TOKEN_HUB_ADMIN_WITH_SUB, TOKEN_MEMBER, TOKEN_OWNER, TOKEN_STRANGER

AUTH_HEADERS = {"Authorization": "Bearer not-checked"}
VALID_BODY = {"credits": "100", "reason": "welcome credits"}


@pytest.fixture
def api() -> Iterator[TestClient]:
    saved = dict(app.dependency_overrides)
    app.dependency_overrides[get_session] = lambda: object()

    yield TestClient(app)

    app.dependency_overrides.clear()
    app.dependency_overrides.update(saved)


@pytest.fixture
def authenticate_as(api: TestClient) -> Callable[[dict[str, Any]], None]:
    def _authenticate_as(claims: dict[str, Any]) -> None:
        app.dependency_overrides[decode_jwt_token] = lambda: claims

    return _authenticate_as


def grant_url(workspace: str = "workspace1", grant_id: object = None) -> str:
    return f"/workspaces/{workspace}/accounting/grants/{grant_id or uuid4()}"


@pytest.mark.parametrize(
    ("body", "grant_id"),
    [
        pytest.param({"credits": "0", "reason": "r"}, None, id="zero-credits"),
        pytest.param({"credits": "0.000", "reason": "r"}, None, id="zero-credits-with-decimals"),
        pytest.param({"credits": "-5", "reason": "r"}, None, id="negative-credits"),
        pytest.param({"credits": "lots", "reason": "r"}, None, id="non-numeric-credits"),
        pytest.param({"credits": "NaN", "reason": "r"}, None, id="nan-credits"),
        pytest.param({"credits": "Infinity", "reason": "r"}, None, id="infinite-credits"),
        pytest.param({"credits": "1.2.3", "reason": "r"}, None, id="two-decimal-points"),
        pytest.param({"credits": "1.5abc", "reason": "r"}, None, id="fraction-with-trailing-garbage"),
        pytest.param({"credits": "100", "reason": ""}, None, id="empty-reason"),
        pytest.param({"credits": "100", "reason": "   "}, None, id="whitespace-reason"),
        pytest.param({"credits": "100"}, None, id="missing-reason"),
        pytest.param({"reason": "r"}, None, id="missing-credits"),
        pytest.param(VALID_BODY | {"workspace": "other"}, None, id="unknown-field"),
        pytest.param(VALID_BODY, "not-a-uuid", id="grant-id-not-a-uuid"),
    ],
)
def test_grant_bad_request_is_a_422(
    api: TestClient,
    authenticate_as: Callable[[dict[str, Any]], None],
    body: dict[str, Any],
    grant_id: str | None,
) -> None:
    authenticate_as(TOKEN_HUB_ADMIN_WITH_SUB)

    response = api.put(grant_url(grant_id=grant_id), json=body, headers=AUTH_HEADERS)

    assert response.status_code == 422, response.text


@pytest.mark.parametrize(
    "token",
    [
        pytest.param(TOKEN_STRANGER, id="stranger"),
        pytest.param(TOKEN_MEMBER, id="member-of-the-workspace"),
        pytest.param(TOKEN_ADMIN, id="admin-of-the-workspace"),
        pytest.param(TOKEN_OWNER | {"workspaces-owned": ["workspace1"]}, id="owner-of-the-workspace"),
    ],
)
def test_grant_by_a_user_who_is_not_a_hub_admin_is_a_403(
    api: TestClient, authenticate_as: Callable[[dict[str, Any]], None], token: dict[str, Any]
) -> None:
    authenticate_as(token | {"sub": str(uuid4())})

    response = api.put(grant_url(), json=VALID_BODY, headers=AUTH_HEADERS)

    assert response.status_code == 403, response.text


def test_grant_without_a_token_is_a_401(api: TestClient) -> None:
    response = api.put(grant_url(), json=VALID_BODY)

    assert response.status_code == 401, response.text


@pytest.mark.parametrize(
    "sub",
    [pytest.param(None, id="no-sub"), pytest.param("not-a-uuid", id="sub-not-a-uuid")],
)
def test_grant_by_a_hub_admin_whose_token_names_no_user_is_a_401(
    api: TestClient, authenticate_as: Callable[[dict[str, Any]], None], sub: str | None
) -> None:
    claims = {key: value for key, value in TOKEN_HUB_ADMIN_WITH_SUB.items() if key != "sub"}
    authenticate_as(claims if sub is None else claims | {"sub": sub})

    response = api.put(grant_url(), json=VALID_BODY, headers=AUTH_HEADERS)

    assert response.status_code == 401, response.text
