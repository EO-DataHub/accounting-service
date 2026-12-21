import re
import uuid
from collections.abc import Callable
from contextlib import AbstractContextManager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from http import HTTPStatus
from typing import Any

import pytest
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from sqlalchemy import select
from sqlalchemy.orm.session import Session

from accounting_service import models
from accounting_service.app.app import app as fastapi_app
from accounting_service.app.authz import decode_jwt_token
from tests.conftest import (
    TOKEN_MEMBER,
    TOKEN_STRANGER,
)
from tests.integration.test_models import gen_billingitem_data

# The `client` fixture authenticates as a hub_admin, which satisfies every tier
# check. Tests below that care about authorisation use `authenticate_as`.

MOCK_TOKEN = "your_mock_jwt_token_here"
AUTH_HEADERS = {"Authorization": f"Bearer {MOCK_TOKEN}"}


def test_workspace_usage_data_returns_correct_items_from_db(db_session: Session, client: TestClient) -> None:
    ############# Setup
    uid = uuid.uuid4()
    event_uuids, _account_uuids, _item_uuids = gen_billingitem_data(
        db_session,
        [
            {
                "workspace": "workspace1",
                "event_start": datetime(2024, 1, 16, 6, 10, 0),
                "sku": "sku1",
            },
            {
                "workspace": "workspace2",
                "event_start": datetime(2024, 1, 16, 7, 5, 0),
                "sku": "sku2",
                "quantity": "1.23",
                "user": uid,
            },
        ],
    )

    ############# Test
    response = client.get(
        "/workspaces/workspace2/accounting/usage-data",
        headers=AUTH_HEADERS,
    )

    ############# Behaviour check
    assert response.status_code == 200
    assert response.json() == [
        {
            "uuid": str(event_uuids[1]),
            "event_start": "2024-01-16T07:05:00Z",
            "event_end": "2024-01-16T07:10:00Z",
            "item": "sku2",
            "user": str(uid),
            "workspace": "workspace2",
            "quantity": 1.23,
            "credits": "0",
        }
    ]


def test_workspace_usage_data_correctly_paged(db_session: Session, client: TestClient) -> None:
    ############# Setup
    _event_uuids, _account_uuids, _item_uuids = gen_billingitem_data(
        db_session,
        [
            {
                "workspace": "workspace1",
                "event_start": datetime(2024, 1, 16, 6, 10, 0),
                "sku": "sku1",
            },
            {
                "workspace": "workspace3",
                "event_start": datetime(2024, 1, 16, 7, 5, 0),
                "sku": "sku3",
            },
            {
                "workspace": "workspace1",
                "event_start": datetime(2024, 1, 16, 7, 10, 0),
                "sku": "sku2",
            },
            {
                "workspace": "workspace1",
                "event_start": datetime(2024, 1, 16, 8, 10, 0),
                "sku": "sku1",
            },
        ],
    )

    ############# Test
    response_page1 = client.get(
        "/workspaces/workspace1/accounting/usage-data?limit=2",
        headers=AUTH_HEADERS,
    )

    after = response_page1.json()[1]["uuid"]
    response_page2 = client.get(
        f"/workspaces/workspace1/accounting/usage-data?limit=2&after={after}",
        headers=AUTH_HEADERS,
    )

    ############# Behaviour check
    assert response_page1.status_code == 200
    assert response_page2.status_code == 200

    page1 = response_page1.json()
    page2 = response_page2.json()
    assert len(page1) == 2
    assert len(page2) == 1

    # Results should always be in ascending time order.
    assert datetime.fromisoformat(page1[0]["event_start"]) < datetime.fromisoformat(page1[1]["event_start"])
    assert datetime.fromisoformat(page1[1]["event_start"]) < datetime.fromisoformat(page2[0]["event_start"])


def test_page_after_unknown_event_produces_404(db_session: Session, client: TestClient) -> None:
    response = client.get(
        "/workspaces/workspace1/accounting/usage-data?after=a659b597-7522-411d-a2e0-23f7f5629b16",
        headers=AUTH_HEADERS,
    )

    assert response.status_code == HTTPStatus.NOT_FOUND


@pytest.mark.parametrize(
    ("aggregation", "page_size", "results"),
    [
        pytest.param(
            "",
            100,
            [
                [
                    {"event_start": "2025-01-01T00:00:00Z", "item": "sku1", "quantity": 0.01},
                    {"event_start": "2025-01-01T02:00:00Z", "item": "sku1", "quantity": 0.1},
                    {"event_start": "2025-01-01T02:00:00Z", "item": "sku2", "quantity": 0.2},
                    {"event_start": "2025-01-01T23:00:00Z", "item": "sku1", "quantity": 1.0},
                    {"event_start": "2025-01-02T02:00:00Z", "item": "sku1", "quantity": 0.2},
                    {"event_start": "2025-02-02T00:00:00Z", "item": "sku1", "quantity": 0.4},
                ],
                [],
            ],
        ),
        pytest.param(
            "day",
            100,
            [
                [
                    {"event_start": "2025-01-01T00:00:00Z", "item": "sku1", "quantity": 1.11},
                    {"event_start": "2025-01-01T00:00:00Z", "item": "sku2", "quantity": 0.2},
                    {"event_start": "2025-01-02T00:00:00Z", "item": "sku1", "quantity": 0.2},
                    {"event_start": "2025-02-02T00:00:00Z", "item": "sku1", "quantity": 0.4},
                ],
                [],
            ],
        ),
        pytest.param(
            "day",
            3,
            [
                [
                    {"event_start": "2025-01-01T00:00:00Z", "item": "sku1", "quantity": 1.11},
                    {"event_start": "2025-01-01T00:00:00Z", "item": "sku2", "quantity": 0.2},
                    {"event_start": "2025-01-02T00:00:00Z", "item": "sku1", "quantity": 0.2},
                ],
                [
                    {"event_start": "2025-02-02T00:00:00Z", "item": "sku1", "quantity": 0.4},
                ],
            ],
        ),
        pytest.param(
            "day",
            2,
            [
                [
                    {"event_start": "2025-01-01T00:00:00Z", "item": "sku1", "quantity": 1.11},
                    {"event_start": "2025-01-01T00:00:00Z", "item": "sku2", "quantity": 0.2},
                ],
                [
                    {"event_start": "2025-01-02T00:00:00Z", "item": "sku1", "quantity": 0.2},
                    {"event_start": "2025-02-02T00:00:00Z", "item": "sku1", "quantity": 0.4},
                ],
            ],
        ),
        # 2025-01-01 is a Wednesday, so its week starts in the previous year.
        pytest.param(
            "week",
            100,
            [
                [
                    {"event_start": "2024-12-30T00:00:00Z", "item": "sku1", "quantity": 1.31},
                    {"event_start": "2024-12-30T00:00:00Z", "item": "sku2", "quantity": 0.2},
                    {"event_start": "2025-01-27T00:00:00Z", "item": "sku1", "quantity": 0.4},
                ],
                [],
            ],
        ),
        pytest.param(
            "quarter",
            100,
            [
                [
                    {"event_start": "2025-01-01T00:00:00Z", "item": "sku1", "quantity": 1.71},
                    {"event_start": "2025-01-01T00:00:00Z", "item": "sku2", "quantity": 0.2},
                ],
                [],
            ],
        ),
        pytest.param(
            "month",
            100,
            [
                [
                    {"event_start": "2025-01-01T00:00:00Z", "item": "sku1", "quantity": 1.31},
                    {"event_start": "2025-01-01T00:00:00Z", "item": "sku2", "quantity": 0.2},
                    {"event_start": "2025-02-01T00:00:00Z", "item": "sku1", "quantity": 0.4},
                ],
                [],
            ],
        ),
    ],
)
def test_workspace_usage_data_correctly_time_aggregated(
    db_session: Session, client: TestClient, aggregation: str, page_size: int, results: list[list[dict[str, Any]]]
) -> None:
    ############# Setup
    _event_uuids, _account_uuids, _item_uuids = gen_billingitem_data(
        db_session,
        [
            {
                "workspace": "workspace1",
                "event_start": datetime(2025, 1, 1, 0, 0, 0),
                "event_end": datetime(2025, 1, 1, 1, 0, 0),
                "quantity": 0.01,
                "sku": "sku1",
            },
            {
                "workspace": "workspace1",
                "event_start": datetime(2025, 1, 1, 2, 0, 0),
                "event_end": datetime(2025, 1, 1, 3, 0, 0),
                "quantity": 0.1,
                "sku": "sku1",
            },
            {
                "workspace": "workspace1",
                "event_start": datetime(2025, 1, 1, 23, 0, 0),
                "event_end": datetime(2025, 1, 2, 0, 0, 0),
                "quantity": 1,
                "sku": "sku1",
            },
            {
                "workspace": "workspace1",
                "event_start": datetime(2025, 1, 2, 2, 0, 0),
                "event_end": datetime(2025, 1, 2, 3, 0, 0),
                "quantity": 0.2,
                "sku": "sku1",
            },
            {
                "workspace": "workspace1",
                "event_start": datetime(2025, 2, 2, 0, 0, 0),
                "event_end": datetime(2025, 2, 3, 0, 0, 0),
                "quantity": 0.4,
                "sku": "sku1",
            },
            {
                "workspace": "workspace1",
                "event_start": datetime(2025, 1, 1, 2, 0, 0),
                "event_end": datetime(2025, 1, 1, 3, 0, 0),
                "quantity": 0.2,
                "sku": "sku2",
            },
            {
                "workspace": "workspace2",
                "event_start": datetime(2025, 1, 1, 2, 0, 0),
                "event_end": datetime(2025, 1, 1, 3, 0, 0),
                "quantity": 0.5,
                "sku": "sku2",
            },
        ],
    )

    db_session.flush()

    ############# Test
    # Omitted rather than sent empty. The parameter is a closed enum, so "" is rejected like
    # any other value that is not a period.
    aggregation_param = f"&time-aggregation={aggregation}" if aggregation else ""

    response_pages = [
        client.get(
            f"/workspaces/workspace1/accounting/usage-data?limit={page_size}{aggregation_param}",
            headers=AUTH_HEADERS,
        )
    ]

    after = response_pages[0].json()[-1]["uuid"]
    response_pages.append(
        client.get(
            f"/workspaces/workspace1/accounting/usage-data?limit={page_size}&after={after}{aggregation_param}",
            headers=AUTH_HEADERS,
        )
    )

    ############# Behaviour check
    for page in [0, 1]:
        response_page = response_pages[page]

        assert response_page.status_code == 200

        response_json = response_page.json()
        expected_json = results[page]

        assert len(response_json) == len(expected_json)
        for i in range(len(response_json)):
            print(f"{response_json[i]=}, {expected_json[i]=}")
            assert response_json[i]["item"] == expected_json[i]["item"]
            # Approximate: quantity is a float, and SUM adds in no fixed order.
            assert response_json[i]["quantity"] == pytest.approx(expected_json[i]["quantity"])
            assert response_json[i]["event_start"] == expected_json[i]["event_start"]


def test_account_usage_data_returns_correct_items_from_db(db_session: Session, client: TestClient) -> None:
    ############# Setup

    account_uuid = uuid.uuid4()
    db_session.add(models.WorkspaceAccount(workspace="workspace1", account=account_uuid))
    db_session.add(models.WorkspaceAccount(workspace="workspace3", account=account_uuid))

    uid = uuid.uuid4()
    event_uuids, _account_uuids, _item_uuids = gen_billingitem_data(
        db_session,
        [
            {
                "workspace": "workspace1",
                "event_start": datetime(2024, 1, 16, 6, 10, 0),
                "sku": "sku1",
                "user": uid,
            },
            {
                "workspace": "workspace2",
                "event_start": datetime(2024, 1, 16, 7, 5, 0),
                "sku": "sku2",
                "quantity": "1.23",
            },
            {
                "workspace": "workspace3",
                "event_start": datetime(2024, 1, 16, 7, 5, 0),
                "sku": "sku3",
                "user": uid,
            },
        ],
    )

    ############# Test
    response = client.get(
        f"/accounts/{account_uuid}/accounting/usage-data",
        headers=AUTH_HEADERS,
    )

    ############# Behaviour check
    # We should get data for workspaces 1 and 3 only, in event_start time order.
    assert response.status_code == 200
    assert response.json() == [
        {
            "uuid": str(event_uuids[0]),
            "event_start": "2024-01-16T06:10:00Z",
            "event_end": "2024-01-16T06:15:00Z",
            "item": "sku1",
            "user": str(uid),
            "workspace": "workspace1",
            "quantity": 1.1,
            "credits": "0",
        },
        {
            "uuid": str(event_uuids[2]),
            "event_start": "2024-01-16T07:05:00Z",
            "event_end": "2024-01-16T07:10:00Z",
            "item": "sku3",
            "user": str(uid),
            "workspace": "workspace3",
            "quantity": 1.1,
            "credits": "0",
        },
    ]


def test_skus_list_api_returns_items_in_sku_order(db_session: Session, client: TestClient) -> None:
    """The endpoint queries, orders by SKU, and serialises through BillingItemAPIResult.

    Which fields the model maps is tested in tests/test_api_models.py against in-memory
    objects. What only a database can show is the ordering, and that the handler's return
    value passes response validation.
    """
    ############# Setup
    db_session.add(models.BillingItem(uuid=uuid.uuid4(), sku="sku2", name="Item 2", unit="S"))
    db_session.add(models.BillingItem(uuid=uuid.uuid4(), sku="sku1", name="Item 1", unit="GBh"))

    ############# Test
    response = client.get("/accounting/skus")

    ############# Behaviour check
    assert response.status_code == 200
    assert [item["sku"] for item in response.json()] == ["sku1", "sku2"]


def test_skus_api_returns_the_requested_item(db_session: Session, client: TestClient) -> None:
    """Lookup by SKU reaches the right row. Field mapping is covered elsewhere."""
    ############# Setup
    wanted = uuid.uuid4()
    db_session.add(models.BillingItem(uuid=wanted, sku="sku1", name="Item 1", unit="GBh"))
    db_session.add(models.BillingItem(uuid=uuid.uuid4(), sku="sku2", name="Item 2", unit="S"))

    ############# Test
    response = client.get("/accounting/skus/sku1")

    ############# Behaviour check
    assert response.status_code == 200
    assert response.json()["uuid"] == str(wanted)


def test_skus_api_returns_404_for_unknown_item(db_session: Session, client: TestClient) -> None:
    ############# Test
    response = client.get("/accounting/skus/nonexistent-sku")

    ############# Behaviour check
    assert response.status_code == 404
    assert response.json() == {"detail": "SKU not known"}


@pytest.mark.parametrize(
    ("claims", "expected_status"),
    [
        pytest.param(TOKEN_MEMBER, 200, id="a-member-gets-through"),
        pytest.param(TOKEN_STRANGER, 401, id="a-stranger-does-not"),
    ],
)
def test_usage_data_is_behind_the_workspace_dependency(
    client: TestClient,
    authenticate_as: Callable[[dict[str, Any]], None],
    claims: dict[str, Any],
    expected_status: int,
) -> None:
    """The route actually has require_workspace attached, and it both grants and denies.

    Which tier grants what is tested in tests/test_authz.py, against the functions
    directly, with no database. This pair exists only to show the dependency is wired to
    the route - a decorator that was never added would leave those tests passing and the
    endpoint open.
    """
    authenticate_as(claims)

    response = client.get("/workspaces/workspace1/accounting/usage-data", headers=AUTH_HEADERS)

    assert response.status_code == expected_status


def test_account_usage_data_is_behind_the_account_dependency(
    client: TestClient,
    authenticate_as: Callable[[dict[str, Any]], None],
) -> None:
    """require_account is attached to the account route. See the note above."""
    authenticate_as(TOKEN_MEMBER)

    response = client.get(f"/accounts/{uuid.uuid4()}/accounting/usage-data", headers=AUTH_HEADERS)

    assert response.status_code == 401


def test_prices_api_returns_the_rates_of_the_policy_in_force(db_session: Session, client: TestClient) -> None:
    """The endpoint serves the policy that prices usage now, in SKU order.

    Two things need a query rather than a model test: that a calibration dated in the future
    is not served yet, and that the rates come from the policy `resolve` picks. The decimal
    formatting is covered in tests/test_api_models.py.
    """
    ############# Setup
    db_session.add(models.BillingItem(uuid=uuid.uuid4(), sku="sku1", name="Item a", unit="GBh"))
    db_session.add(models.BillingItem(uuid=uuid.uuid4(), sku="sku2", name="Item b", unit="GBh"))
    db_session.flush()

    in_force = _a_policy(db_session, version=1, valid_from=datetime(2024, 1, 16, tzinfo=UTC), rate="2.34")
    _a_policy(db_session, version=2, valid_from=datetime(2999, 1, 1, tzinfo=UTC), rate="99.99")

    ############# Test
    response = client.get("/accounting/prices")

    ############# Behaviour check
    assert response.status_code == 200
    assert response.json() == [
        {
            "sku": "sku1",
            "credits_per_unit": "2.34",
            "valid_from": "2024-01-16T00:00:00Z",
            "policy_version": in_force.version,
        },
        {
            "sku": "sku2",
            "credits_per_unit": "2.34",
            "valid_from": "2024-01-16T00:00:00Z",
            "policy_version": in_force.version,
        },
    ]


def test_prices_api_is_empty_when_no_policy_is_configured(db_session: Session, client: TestClient) -> None:
    response = client.get("/accounting/prices")

    assert response.status_code == 200
    assert response.json() == []


class TestReadingThePricesAtAnInstant:
    """The same `at` as on /accounting/pricing-policy, through the same dependency.

    What resolution does with an instant is asserted there. What these two ask is that the
    parameter reaches this route as well, and that the role does too - a handler that took
    `at` and never passed it on would leave the other endpoint's tests passing.
    """

    def test_it_serves_the_rates_in_force_then(self, db_session: Session, client: TestClient) -> None:
        _two_policies(db_session)

        response = client.get("/accounting/prices?at=2024-06-01T00:00:00Z", headers=AUTH_HEADERS)

        assert response.status_code == 200
        assert response.json() == [
            {
                "sku": "sku1",
                "credits_per_unit": "2.34",
                "valid_from": "2024-01-16T00:00:00Z",
                "policy_version": 1,
            }
        ]

    def test_it_is_refused_without_the_hub_admin_role(
        self,
        db_session: Session,
        client: TestClient,
        authenticate_as: Callable[[dict[str, Any]], None],
    ) -> None:
        _two_policies(db_session)
        authenticate_as(TOKEN_MEMBER)

        response = client.get("/accounting/prices?at=2024-06-01T00:00:00Z", headers=AUTH_HEADERS)

        assert response.status_code == 401
        assert response.json() == {"detail": "'at' is restricted to hub admins"}


def _a_policy(
    session: Session,
    *,
    version: int,
    valid_from: datetime,
    rate: str,
    configured_at: datetime | None = None,
    multipliers: tuple[tuple[str, str], ...] = (("standard", "1"),),
) -> models.PricingPolicy:
    """A policy rating every stored SKU at the same rate.

    `configured_at` defaults to the column default, which is the transaction timestamp and so
    is the same for every policy a test writes. Pass it where a response asserts on it.
    """
    policy = models.PricingPolicy(version=version, valid_from=valid_from, default_category="standard")

    if configured_at is not None:
        policy.configured_at = configured_at

    policy.rates = [
        models.PricingPolicyRate(item_id=item.uuid, credits_per_unit=Decimal(rate))  # pyright: ignore[reportCallIssue]
        for item in session.execute(select(models.BillingItem)).scalars()
    ]
    policy.category_multipliers = [
        models.PricingPolicyCategoryMultiplier(category=category, multiplier=Decimal(multiplier))  # pyright: ignore[reportCallIssue]
        for category, multiplier in multipliers
    ]
    session.add(policy)
    session.flush()

    return policy


def test_pricing_policy_api_returns_the_whole_rate_card_in_force(db_session: Session, client: TestClient) -> None:
    """One version carrying every rate and every multiplier (D3).

    The same resolution as /accounting/prices, so a calibration dated in the future is not
    served yet; what this adds is the multipliers and the default category.
    """
    ############# Setup
    db_session.add(models.BillingItem(uuid=uuid.uuid4(), sku="sku2", name="Item b", unit="GBh"))
    db_session.add(models.BillingItem(uuid=uuid.uuid4(), sku="sku1", name="Item a", unit="GBh"))
    db_session.flush()

    _a_policy(
        db_session,
        version=1,
        valid_from=datetime(2024, 1, 16, tzinfo=UTC),
        rate="2.34",
        configured_at=datetime(2024, 1, 10, 9, 30, tzinfo=UTC),
        multipliers=(("standard", "1"), ("academic", "0.5")),
    )
    _a_policy(db_session, version=2, valid_from=datetime(2999, 1, 1, tzinfo=UTC), rate="99.99")

    ############# Test
    response = client.get("/accounting/pricing-policy", headers=AUTH_HEADERS)

    ############# Behaviour check
    assert response.status_code == 200
    assert response.json() == {
        "version": 1,
        "valid_from": "2024-01-16T00:00:00Z",
        "configured_at": "2024-01-10T09:30:00Z",
        "default_category": "standard",
        "rates": [
            {"sku": "sku1", "credits_per_unit": "2.34"},
            {"sku": "sku2", "credits_per_unit": "2.34"},
        ],
        "category_multipliers": [
            {"category": "academic", "multiplier": "0.5"},
            {"category": "standard", "multiplier": "1"},
        ],
    }


def test_pricing_policy_api_is_404_when_nothing_is_configured(db_session: Session, client: TestClient) -> None:
    """A single object, so absence is a 404 where /accounting/prices returns an empty list."""
    response = client.get("/accounting/pricing-policy", headers=AUTH_HEADERS)

    assert response.status_code == 404
    assert response.json() == {"detail": "No pricing policy has been configured"}


def _two_policies(session: Session) -> None:
    """One priced from 2024, one from 2025, the second configured after the first."""
    session.add(models.BillingItem(uuid=uuid.uuid4(), sku="sku1", name="Item a", unit="GBh"))
    session.flush()

    _a_policy(
        session,
        version=1,
        valid_from=datetime(2024, 1, 16, tzinfo=UTC),
        rate="2.34",
        configured_at=datetime(2024, 1, 10, tzinfo=UTC),
    )
    _a_policy(
        session,
        version=2,
        valid_from=datetime(2025, 6, 1, tzinfo=UTC),
        rate="5.00",
        configured_at=datetime(2025, 5, 20, tzinfo=UTC),
    )


class TestReadingThePolicyAtAnInstant:
    """`at` answers what priced usage then, rather than what prices it now.

    T11 left version history unserved as an audit read rather than a product one. This is
    that read, one instant at a time, and the role is what keeps the distinction.
    """

    def test_it_serves_the_policy_in_force_then(self, db_session: Session, client: TestClient) -> None:
        _two_policies(db_session)

        response = client.get("/accounting/pricing-policy?at=2024-06-01T00:00:00Z", headers=AUTH_HEADERS)

        assert response.status_code == 200
        assert response.json()["version"] == 1
        assert response.json()["rates"] == [{"sku": "sku1", "credits_per_unit": "2.34"}]

    def test_omitting_it_still_serves_the_policy_in_force_now(self, db_session: Session, client: TestClient) -> None:
        _two_policies(db_session)

        response = client.get("/accounting/pricing-policy", headers=AUTH_HEADERS)

        assert response.status_code == 200
        assert response.json()["version"] == 2

    def test_an_instant_before_every_policy_is_priced_by_the_earliest(
        self, db_session: Session, client: TestClient
    ) -> None:
        """D10, and resolution's rule rather than this endpoint's: usage recorded before any
        policy covered it is priced by the first one, so asking about that time answers the
        same way rather than 404ing.
        """
        _two_policies(db_session)

        response = client.get("/accounting/pricing-policy?at=1999-01-01T00:00:00Z", headers=AUTH_HEADERS)

        assert response.status_code == 200
        assert response.json()["version"] == 1

    def test_a_timestamp_with_no_offset_is_read_as_utc(self, db_session: Session, client: TestClient) -> None:
        _two_policies(db_session)

        response = client.get("/accounting/pricing-policy?at=2024-06-01T00:00:00", headers=AUTH_HEADERS)

        assert response.status_code == 200
        assert response.json()["version"] == 1

    def test_it_is_refused_without_the_hub_admin_role(
        self,
        db_session: Session,
        client: TestClient,
        authenticate_as: Callable[[dict[str, Any]], None],
    ) -> None:
        """Refused, not ignored. A caller told today's rates in answer to a question about
        January would read them as January's.
        """
        _two_policies(db_session)
        authenticate_as(TOKEN_MEMBER)

        response = client.get("/accounting/pricing-policy?at=2024-06-01T00:00:00Z", headers=AUTH_HEADERS)

        assert response.status_code == 401
        assert response.json() == {"detail": "'at' is restricted to hub admins"}

    def test_the_read_without_it_is_open_to_any_token(
        self,
        db_session: Session,
        client: TestClient,
        authenticate_as: Callable[[dict[str, Any]], None],
    ) -> None:
        """The product read is unchanged: the role guards the parameter, not the endpoint."""
        _two_policies(db_session)
        authenticate_as(TOKEN_STRANGER)

        response = client.get("/accounting/pricing-policy", headers=AUTH_HEADERS)

        assert response.status_code == 200
        assert response.json()["version"] == 2


# Every route this service serves that needs a token.
# Listed rather than discovered so that adding an endpoint means adding a line here, and a
# route that reaches production without authorisation cannot do so quietly.
EVERY_ROUTE = {
    "GET /workspaces/{workspace}/accounting/usage-data",
    "GET /workspaces/{workspace}/accounting/balance",
    "GET /workspaces/{workspace}/accounting/allowance",
    "PUT /workspaces/{workspace}/accounting/allowance",
    "DELETE /workspaces/{workspace}/accounting/allowance",
    "PUT /workspaces/{workspace}/accounting/grants/{grant_id}",
    "GET /workspaces/{workspace}/accounting/ledger",
    "GET /workspaces/{workspace}/accounting/ledger/{transaction}",
    "GET /accounts/{account_id}/accounting/usage-data",
    "GET /accounting/usage-data",
    "GET /accounting/workspaces",
    "GET /accounting/allowance/default",
    "PUT /accounting/allowance/default",
    "GET /accounting/skus",
    "GET /accounting/skus/{sku}",
    "GET /accounting/prices",
    "GET /accounting/pricing-policy",
}

# Answer without a token; each carries no data.
PUBLIC_ROUTES = {"GET /accounting/health"}


def _fill(path: str) -> str:
    """A concrete URL for a route template.

    Unrecognised parameters become UUIDs, because those are the ones that would answer 422
    on a bad value and hide the 401 this is looking for.
    """
    named = {"workspace": "workspace1", "sku": "sku1"}

    return re.sub(r"\{(\w+)\}", lambda match: named.get(match.group(1), str(uuid.uuid4())), path)


def test_only_public_routes_answer_without_a_token(db_session: Session, client: TestClient) -> None:
    """Nothing this service serves is anonymously readable except the data-free public routes.

    The rates and the SKU list were open until the rule was settled; they are not now. The
    workspace and account endpoints reach `decode_jwt_token` through their own authorisation
    dependency, the rest through `require_token`, and this does not care which.

    The decode override has to come off for the real dependency to run, so this is the only
    test here that sees the bearer scheme itself.
    """
    fastapi_app.dependency_overrides.pop(decode_jwt_token)

    served = {
        f"{method} {route.path}"
        for route in fastapi_app.routes
        if isinstance(route, APIRoute)
        for method in (route.methods or set()) - {"HEAD", "OPTIONS"}
    }

    assert served == EVERY_ROUTE | PUBLIC_ROUTES

    for route in sorted(EVERY_ROUTE):
        method, path = route.split(" ", 1)
        response = client.request(method, _fill(path))

        assert response.status_code == 401, f"{route} answered {response.status_code} without a token"

    for route in sorted(PUBLIC_ROUTES):
        method, path = route.split(" ", 1)
        response = client.request(method, path)

        assert response.status_code == 200, f"{route} answered {response.status_code} without a token"


def test_usage_data_query_count_does_not_grow_with_the_page(
    db_session: Session,
    client: TestClient,
    counting_selects: Callable[[], AbstractContextManager[list[str]]],
) -> None:
    """Reading a page of usage data costs the same number of queries whatever its size.

    The join in find_billing_events exists for the ordering and paging predicates and does
    not populate `item`, so reading the SKU on the way out used to cost one query per row: a
    page of 100 events issued 101 queries. A selectinload fixes it, and nothing else in the
    suite would notice if it were removed, because the responses stay correct either way.

    Asserted as a shape rather than a magic number: the count must not depend on the number
    of rows. Distinct SKUs per event, so a lazy load could not be served from the identity
    map and would show up here.
    """
    ############# Setup
    gen_billingitem_data(
        db_session,
        [
            {
                "workspace": "wsCount",
                "event_start": datetime(2025, 1, 1, 0, 0) + timedelta(minutes=minute),
                "sku": f"count-sku{minute}",
            }
            for minute in range(40)
        ],
    )
    db_session.commit()

    ############# Test
    counts = {}
    for limit in (4, 40):
        with counting_selects() as statements:
            response = client.get(
                f"/workspaces/wsCount/accounting/usage-data?limit={limit}",
                headers=AUTH_HEADERS,
            )
        assert len(response.json()) == limit
        counts[limit] = len(statements)

    ############# Behaviour check
    assert counts[4] == counts[40], f"query count grew with the page size: {counts}"
    assert counts[40] <= 3, f"expected a small constant number of queries, got {counts[40]}"
