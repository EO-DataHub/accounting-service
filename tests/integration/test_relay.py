"""Acceptance tests for T16 stage 6: the relay that publishes credit status transitions.

From docs/plans/credit-status-transitions.md, criteria P1-P7, P9 and P10. P8 is about the
settings alone and needs no database, so it is in tests/test_relay_settings.py. The ingester's
timer thread, which calls `tick` every `TRANSITION_RELAY_INTERVAL` seconds, is not tested here:
these tests call `tick` themselves.

**The relay.** `TransitionRelay.tick(session, producer)` in `accounting_service.relay`. The plan
does not say what the constructor takes, so every relay here is made by `a_relay()`, which calls
it with no arguments. That works whether `tick` is an instance method or a static one. The
module is looked up when a test runs rather than imported at the top, so that until it exists
the tests fail one by one rather than breaking collection of the module.

**The producer.** A fake that records each `send(message, partition_key=...)` and can be told to
raise on its Nth call. The plan says a send that raises has failed. The tests assert on the
`WorkspaceCreditStatusTransition` objects it receives, and encode each one with the `JsonSchema`
the real producer is made with, to check the fields that would go on the wire.

**Transitions.** Made only through the writers the plan names, with the helpers of
test_credit_status.py: a debit is a billing event consumed by the ingester, a credit is
`billing-admin grant`, and an allowance is changed over HTTP or with `billing-admin`. Unless a
test sets one, a workspace has the default allowance of 100 (A9). Transitions are read through
`credit_status_transitions(session, workspace)`, oldest first, in a fresh session.

Every test but P7 runs in the test's transaction, which is rolled back afterwards: the relay's
commit releases a savepoint. P7 needs two relays on two real connections, so it runs on a
database of its own, as S12 does.
"""

import contextlib
import importlib
import json
import logging
import os
import subprocess
import sys
import threading
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeoutError
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from click.testing import Result
from eodhp_utils.pulsar.messages import WorkspaceCreditStatusTransition
from fastapi.testclient import TestClient
from pulsar.schema import JsonSchema
from sqlalchemy import Connection, Engine, create_engine, text
from sqlalchemy.orm import Session, sessionmaker
from testcontainers.community.postgres import PostgresContainer

from accounting_service import models
from dev import billing_admin
from tests.conftest import TOKEN_HUB_ADMIN_WITH_SUB
from tests.integration.test_credit_status import (
    IN_ALLOWANCE,
    IN_CREDIT,
    OVERDRAWN,
    a_usage_message,
    cli_runner_on,
    consume,
    load_policy,
)

REPO_ROOT = Path(__file__).resolve().parents[2]

CONTRACT_FIELDS = {"uuid", "workspace", "status", "previous_status", "balance", "allowance", "at"}

AUTH_HEADERS = {"Authorization": "Bearer your_mock_jwt_token_here"}
REASON = "relay test"


# The relay, looked up when called. See the module docstring.


def a_relay() -> Any:  # noqa: ANN401 - the class does not exist yet
    """A `TransitionRelay`, made with no arguments: the plan names none."""
    return importlib.import_module("accounting_service.relay").TransitionRelay()


# The fake producer


class SendFailedError(Exception):
    """What the fake producer raises when told to fail."""


@dataclass
class Sent:
    message: WorkspaceCreditStatusTransition
    partition_key: str | None


@dataclass
class FakeProducer:
    """Records each `send(message, partition_key=...)`. Raises on call number `fail_on`, counting
    from 1, and records nothing for that call."""

    fail_on: int | None = None
    calls: int = 0
    sent: list[Sent] = field(default_factory=list)

    def send(self, message: WorkspaceCreditStatusTransition, partition_key: str | None = None, **_: object) -> None:
        self.calls += 1
        if self.calls == self.fail_on:
            raise SendFailedError(f"send {self.calls} failed")
        self.sent.append(Sent(message, partition_key))

    @property
    def uuids(self) -> list[str]:
        return [str(sent.message.uuid) for sent in self.sent]


def on_the_wire(message: WorkspaceCreditStatusTransition) -> dict[str, Any]:
    """The message as the producer's `JsonSchema` encodes it."""
    return json.loads(JsonSchema(WorkspaceCreditStatusTransition).encode(message))


def contract_fields(message: WorkspaceCreditStatusTransition) -> dict[str, Any]:
    return {name: getattr(message, name) for name in sorted(CONTRACT_FIELDS)}


# Fixtures


@pytest.fixture
def rated(db_session: Session) -> None:
    """A pricing policy that rates the test SKU at 1 credit per unit."""
    load_policy(db_session)


@pytest.fixture
def billing_admin_cli(db_connection: Connection, monkeypatch: pytest.MonkeyPatch) -> Callable[..., Result]:
    """`billing-admin` inside the test's transaction."""
    return cli_runner_on(db_connection, monkeypatch)


@pytest.fixture
def ingest(rated: None, db_session_factory: sessionmaker[Session]) -> Callable[[str, int], None]:
    """Debit `credits` from a workspace by the ingester consuming one billing event."""

    def _ingest(workspace: str, credits: int) -> None:
        failures = consume(db_session_factory, a_usage_message(workspace, credits))
        assert not failures.any_permanent()
        assert not failures.any_temporary()

    return _ingest


@pytest.fixture
def grant(billing_admin_cli: Callable[..., Result]) -> Callable[[str, str], None]:
    """Credit a workspace with `billing-admin grant`. The amount is a decimal string."""

    def _grant(workspace: str, amount: str) -> None:
        result = billing_admin_cli("grant", "--workspace", workspace, "--amount", amount, "--reason", REASON)
        assert result.exit_code == 0, result.output

    return _grant


@pytest.fixture
def set_override_with_the_cli(billing_admin_cli: Callable[..., Result]) -> Callable[[str, str], None]:
    """`billing-admin set-allowance WORKSPACE AMOUNT`. `AMOUNT` may be `unlimited`."""

    def _set(workspace: str, amount: str) -> None:
        result = billing_admin_cli("set-allowance", workspace, amount, "--reason", REASON)
        assert result.exit_code == 0, result.output

    return _set


@pytest.fixture
def recorded(db_session_factory: sessionmaker[Session]) -> Callable[[str], list[Any]]:
    """The workspace's recorded transitions, oldest first, read in a fresh session."""

    def _recorded(workspace: str) -> list[Any]:
        with db_session_factory() as session:
            return list(models.credit_status_transitions(session, workspace))

    return _recorded


@pytest.fixture
def tick(db_session_factory: sessionmaker[Session]) -> Callable[[FakeProducer], int]:
    """One tick of a relay, in a fresh session in the test's transaction. Returns what it returns."""

    def _tick(producer: FakeProducer) -> int:
        with db_session_factory() as session:
            return a_relay().tick(session, producer)

    return _tick


def oldest_first(*transitions: Sequence[Any]) -> list[Any]:
    """Several workspaces' transitions merged in the order they were recorded."""
    return sorted((t for listed in transitions for t in listed), key=lambda t: t.at)


def uuids(transitions: Sequence[Any]) -> list[str]:
    return [str(t.uuid) for t in transitions]


def assert_message_is(message: WorkspaceCreditStatusTransition, transition: Any) -> None:  # noqa: ANN401 - the plan does not fix the class
    """The message carries exactly the contract's fields, with the transition's values."""
    assert isinstance(message, WorkspaceCreditStatusTransition)

    wire = on_the_wire(message)
    assert set(wire) == CONTRACT_FIELDS

    assert wire["uuid"] == str(transition.uuid)
    assert wire["workspace"] == transition.workspace
    assert wire["status"] == str(getattr(transition.status, "value", transition.status))
    assert wire["previous_status"] == str(getattr(transition.previous_status, "value", transition.previous_status))

    assert isinstance(wire["balance"], str)
    assert Decimal(wire["balance"]) == transition.balance

    if transition.allowance is None:
        assert wire["allowance"] is None
    else:
        assert isinstance(wire["allowance"], str)
        assert Decimal(wire["allowance"]) == transition.allowance

    at = datetime.fromisoformat(wire["at"])
    assert at.utcoffset() == timedelta(0), f"`at` is not in UTC: {wire['at']}"
    assert at == transition.at


# P1


def test_p1_a_tick_sends_every_unpublished_transition_and_marks_each_published(
    ingest: Callable[[str, int], None],
    recorded: Callable[[str], list[Any]],
    tick: Callable[[FakeProducer], int],
) -> None:
    """P1. A relay tick sends every unpublished transition and marks each one published."""
    ingest("p1-first-workspace", 40)
    ingest("p1-first-workspace", 70)
    ingest("p1-second-workspace", 150)

    before = recorded("p1-first-workspace") + recorded("p1-second-workspace")
    assert len(before) == 3
    assert all(t.published_at is None for t in before)

    producer = FakeProducer()
    assert tick(producer) == 3

    assert sorted(producer.uuids) == sorted(uuids(before))

    after = recorded("p1-first-workspace") + recorded("p1-second-workspace")
    assert uuids(after) == uuids(before)
    assert all(t.published_at is not None for t in after)


# P2


def test_p2_a_tick_sends_oldest_first_across_workspaces_keyed_by_workspace(
    ingest: Callable[[str, int], None],
    grant: Callable[[str, str], None],
    recorded: Callable[[str], list[Any]],
    tick: Callable[[FakeProducer], int],
) -> None:
    """P2. A relay tick sends the transitions in the order they were recorded, with the
    workspace name as the message key. The workspaces' transitions are recorded interleaved."""
    ingest("p2-b-workspace", 10)  # b: in_credit -> in_allowance
    ingest("p2-a-workspace", 10)  # a: in_credit -> in_allowance
    ingest("p2-c-workspace", 150)  # c: in_credit -> overdrawn
    ingest("p2-a-workspace", 100)  # a: in_allowance -> overdrawn
    grant("p2-b-workspace", "20")  # b: in_allowance -> in_credit

    expected = oldest_first(recorded("p2-a-workspace"), recorded("p2-b-workspace"), recorded("p2-c-workspace"))
    assert [t.workspace for t in expected] == [
        "p2-b-workspace",
        "p2-a-workspace",
        "p2-c-workspace",
        "p2-a-workspace",
        "p2-b-workspace",
    ]

    producer = FakeProducer()
    assert tick(producer) == 5

    assert producer.uuids == uuids(expected)
    for sent, transition in zip(producer.sent, expected, strict=True):
        assert sent.partition_key == transition.workspace
        assert sent.message.workspace == transition.workspace


# P3


LONG_GRANT = "12.345678901234567891"
LONG_BALANCE = Decimal("-187.654321098765432109")  # LONG_GRANT less a debit of 200
LONG_ALLOWANCE = "187.6543210987654321095"


def test_p3_each_message_carries_exactly_the_contracts_fields_and_keeps_every_digit(
    ingest: Callable[[str, int], None],
    grant: Callable[[str, str], None],
    set_override_with_the_cli: Callable[[str, str], None],
    recorded: Callable[[str], list[Any]],
    tick: Callable[[FakeProducer], int],
) -> None:
    """P3. A published message has exactly the fields in the message contract, including
    `previous_status`. `balance` and `allowance` keep every digit of the stored value.
    `allowance` is null when unlimited, and `at` is the transition's `at`, in UTC.

    The long workspace goes overdrawn at a balance with 21 decimal places, then back within an
    override with 22. The unlimited workspace goes overdrawn, then in allowance under an
    unlimited override.
    """
    long = "p3-long-decimals-workspace"
    grant(long, LONG_GRANT)
    ingest(long, 200)
    set_override_with_the_cli(long, LONG_ALLOWANCE)

    unlimited = "p3-unlimited-workspace"
    ingest(unlimited, 150)
    set_override_with_the_cli(unlimited, "unlimited")

    long_transitions = recorded(long)
    assert [(t.previous_status, t.status) for t in long_transitions] == [
        (IN_CREDIT, OVERDRAWN),
        (OVERDRAWN, IN_ALLOWANCE),
    ]
    assert all(t.balance == LONG_BALANCE for t in long_transitions), "the stored balance lost digits"
    assert long_transitions[-1].allowance == Decimal(LONG_ALLOWANCE), "the stored allowance lost digits"

    unlimited_transitions = recorded(unlimited)
    assert [(t.previous_status, t.status) for t in unlimited_transitions] == [
        (IN_CREDIT, OVERDRAWN),
        (OVERDRAWN, IN_ALLOWANCE),
    ]
    assert unlimited_transitions[-1].allowance is None

    expected = oldest_first(long_transitions, unlimited_transitions)

    producer = FakeProducer()
    assert tick(producer) == len(expected)

    assert producer.uuids == uuids(expected)
    for sent, transition in zip(producer.sent, expected, strict=True):
        assert_message_is(sent.message, transition)

    by_uuid = {str(sent.message.uuid): sent.message for sent in producer.sent}
    assert Decimal(by_uuid[str(long_transitions[-1].uuid)].balance) == LONG_BALANCE
    assert Decimal(by_uuid[str(long_transitions[-1].uuid)].allowance) == Decimal(LONG_ALLOWANCE)
    assert by_uuid[str(unlimited_transitions[-1].uuid)].allowance is None


# P4


def test_p4_a_published_transition_is_not_sent_again(
    ingest: Callable[[str, int], None],
    recorded: Callable[[str], list[Any]],
    tick: Callable[[FakeProducer], int],
) -> None:
    """P4. A transition already marked published is not sent again by a later tick. A
    transition recorded between the ticks is the only one the second tick sends."""
    workspace = "p4-workspace"
    ingest(workspace, 40)
    assert tick(FakeProducer()) == 1

    second = FakeProducer()
    assert tick(second) == 0
    assert second.sent == []

    ingest(workspace, 70)
    newer = recorded(workspace)[-1]

    third = FakeProducer()
    assert tick(third) == 1
    assert third.uuids == [str(newer.uuid)]


# P5


@pytest.fixture
def five_transitions(ingest: Callable[[str, int], None], recorded: Callable[[str], list[Any]]) -> list[Any]:
    """Five transitions over three workspaces, oldest first."""
    ingest("p5-a-workspace", 10)
    ingest("p5-b-workspace", 10)
    ingest("p5-a-workspace", 100)
    ingest("p5-c-workspace", 150)
    ingest("p5-b-workspace", 100)

    transitions = oldest_first(recorded("p5-a-workspace"), recorded("p5-b-workspace"), recorded("p5-c-workspace"))
    assert len(transitions) == 5
    return transitions


def published(recorded: Callable[[str], list[Any]], transitions: Sequence[Any]) -> list[bool]:
    """Whether each of the transitions is now published, read afresh."""
    now = {str(t.uuid): t for w in {t.workspace for t in transitions} for t in recorded(w)}
    return [now[str(t.uuid)].published_at is not None for t in transitions]


def tick_that_may_raise(tick: Callable[[FakeProducer], int], producer: FakeProducer) -> None:
    """A tick whose send fails. The plan says the failure is logged, not whether `tick` raises
    it, so the fake's error is allowed through either way."""
    with contextlib.suppress(SendFailedError):
        tick(producer)


def test_p5_a_failed_send_stops_the_tick_and_leaves_it_and_every_later_one_unpublished(
    five_transitions: list[Any],
    recorded: Callable[[str], list[Any]],
    tick: Callable[[FakeProducer], int],
) -> None:
    """P5. If a send fails, that transition stays unpublished and no later transition is sent in
    the same tick. The ones sent before it are published."""
    producer = FakeProducer(fail_on=3)
    tick_that_may_raise(tick, producer)

    assert producer.calls == 3, "the tick went on sending after a failed send"
    assert producer.uuids == uuids(five_transitions[:2])
    assert published(recorded, five_transitions) == [True, True, False, False, False]


def test_p5_the_next_tick_sends_the_failed_transition_first(
    five_transitions: list[Any],
    recorded: Callable[[str], list[Any]],
    tick: Callable[[FakeProducer], int],
) -> None:
    """P5. The next tick sends the failed transition first, then the rest in order."""
    tick_that_may_raise(tick, FakeProducer(fail_on=3))

    retry = FakeProducer()
    assert tick(retry) == 3
    assert retry.uuids == uuids(five_transitions[2:])
    assert published(recorded, five_transitions) == [True] * 5


def test_p5_a_failed_send_is_logged_at_error_level(
    five_transitions: list[Any],
    tick: Callable[[FakeProducer], int],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """P5. The failure is logged at error level."""
    caplog.set_level(logging.ERROR)

    tick_that_may_raise(tick, FakeProducer(fail_on=1))

    assert any(record.levelno == logging.ERROR for record in caplog.records), "no error was logged"


def test_p5_a_tick_with_no_failure_logs_no_error(
    five_transitions: list[Any],
    tick: Callable[[FakeProducer], int],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """P5, the converse, so that the error log above is about the failure."""
    caplog.set_level(logging.ERROR)

    assert tick(FakeProducer()) == 5

    assert not [record for record in caplog.records if record.levelno >= logging.ERROR]


# P6


@pytest.fixture
def hub_admin_api(client: TestClient, authenticate_as: Callable[[dict[str, Any]], None]) -> TestClient:
    """The API as a hub_admin whose token has a `sub`, which an allowance write records (A13)."""
    authenticate_as(TOKEN_HUB_ADMIN_WITH_SUB)
    return client


def assert_written(response: Any) -> None:  # noqa: ANN401 - starlette returns httpx2's or httpx's Response
    assert 200 <= response.status_code < 300, f"{response.status_code}: {response.text}"


def test_p6_transitions_recorded_by_the_api_are_sent_by_a_tick(
    ingest: Callable[[str, int], None],
    hub_admin_api: TestClient,
    recorded: Callable[[str], list[Any]],
    tick: Callable[[FakeProducer], int],
) -> None:
    """P6. Transitions recorded by the API's allowance writes are sent by the relay: setting an
    override, removing it, and changing the default."""
    override = "p6-api-override-workspace"
    following_default = "p6-api-default-workspace"
    ingest(override, 150)
    ingest(following_default, 150)
    assert tick(FakeProducer()) == 2

    assert_written(
        hub_admin_api.put(
            f"/workspaces/{override}/accounting/allowance",
            json={"allowance": "200", "reason": REASON},
            headers=AUTH_HEADERS,
        )
    )
    assert_written(
        hub_admin_api.delete(
            f"/workspaces/{override}/accounting/allowance", params={"reason": REASON}, headers=AUTH_HEADERS
        )
    )
    assert_written(
        hub_admin_api.put(
            "/accounting/allowance/default", json={"allowance": "500", "reason": REASON}, headers=AUTH_HEADERS
        )
    )

    # override: overdrawn -> in_allowance (set), in_allowance -> overdrawn (removed),
    # overdrawn -> in_allowance (default raised). following_default: overdrawn -> in_allowance.
    by_the_api = oldest_first(recorded(override)[1:], recorded(following_default)[1:])
    assert len(by_the_api) == 4
    assert all(t.published_at is None for t in by_the_api)

    producer = FakeProducer()
    assert tick(producer) == 4
    assert producer.uuids == uuids(by_the_api)
    assert all(t.published_at is not None for t in recorded(override) + recorded(following_default))


def test_p6_transitions_recorded_by_billing_admin_are_sent_by_a_tick(
    ingest: Callable[[str, int], None],
    grant: Callable[[str, str], None],
    set_override_with_the_cli: Callable[[str, str], None],
    recorded: Callable[[str], list[Any]],
    tick: Callable[[FakeProducer], int],
) -> None:
    """P6. Transitions recorded by `billing-admin grant` and `billing-admin set-allowance` are
    sent by the relay."""
    granted = "p6-cli-grant-workspace"
    overridden = "p6-cli-override-workspace"
    ingest(granted, 50)
    ingest(overridden, 150)
    assert tick(FakeProducer()) == 2

    grant(granted, "60")  # in_allowance -> in_credit
    set_override_with_the_cli(overridden, "200")  # overdrawn -> in_allowance

    by_the_cli = oldest_first(recorded(granted)[1:], recorded(overridden)[1:])
    assert [(t.workspace, t.status) for t in by_the_cli] == [(granted, IN_CREDIT), (overridden, IN_ALLOWANCE)]

    producer = FakeProducer()
    assert tick(producer) == 2
    assert producer.uuids == uuids(by_the_cli)
    assert all(t.published_at is not None for t in recorded(granted) + recorded(overridden))


# P9


def resend_status(cli: Callable[..., Result], *args: str) -> Result:
    """`billing-admin resend-status ARGS...`, after checking the command exists, so that a test
    expecting it to fail cannot pass on click's "No such command"."""
    assert "resend-status" in billing_admin.cli.commands, "billing-admin has no resend-status command"
    return cli("resend-status", *args)


def test_p9_resend_status_makes_the_next_tick_send_the_latest_transition_again(
    ingest: Callable[[str, int], None],
    billing_admin_cli: Callable[..., Result],
    recorded: Callable[[str], list[Any]],
    tick: Callable[[FakeProducer], int],
) -> None:
    """P9. `billing-admin resend-status WORKSPACE` makes the next tick send the workspace's latest
    transition again, with the same `uuid` and fields. It records no new transition, the
    transition keeps the time it was first published, and a further tick does not send it
    again."""
    workspace = "p9-workspace"
    ingest(workspace, 40)
    ingest(workspace, 70)

    first = FakeProducer()
    assert tick(first) == 2
    before = recorded(workspace)
    latest = before[-1]
    first_publication = {str(t.uuid): t.published_at for t in before}
    (originally,) = [sent.message for sent in first.sent if sent.message.uuid == str(latest.uuid)]

    result = resend_status(billing_admin_cli, workspace)
    assert result.exit_code == 0, result.output

    again = FakeProducer()
    assert tick(again) == 1
    (resent,) = again.sent
    assert resent.partition_key == workspace
    assert contract_fields(resent.message) == contract_fields(originally)
    assert_message_is(resent.message, latest)

    after = recorded(workspace)
    assert uuids(after) == uuids(before), "a resend recorded a transition"
    assert {str(t.uuid): t.published_at for t in after} == first_publication, "a resend changed `published_at`"

    further = FakeProducer()
    assert tick(further) == 0
    assert further.sent == []


def test_p9_resend_status_for_a_workspace_with_no_transition_fails_and_sends_nothing(
    ingest: Callable[[str, int], None],
    grant: Callable[[str, str], None],
    billing_admin_cli: Callable[..., Result],
    tick: Callable[[FakeProducer], int],
) -> None:
    """P9. For a workspace with no transition, the command fails and nothing is sent. Another
    workspace has a published transition, which must not go out either. The workspace in
    question has a balance, so it is known to the service."""
    ingest("p9-other-workspace", 40)
    assert tick(FakeProducer()) == 1

    no_transition = "p9-no-transition-workspace"
    grant(no_transition, "10")

    result = resend_status(billing_admin_cli, no_transition)
    assert result.exit_code != 0, result.output

    producer = FakeProducer()
    assert tick(producer) == 0
    assert producer.sent == []


def test_p9_resend_status_for_a_workspace_the_service_has_never_seen_fails(
    billing_admin_cli: Callable[..., Result],
    tick: Callable[[FakeProducer], int],
) -> None:
    """P9. A workspace with no transition because the service has never heard of it."""
    result = resend_status(billing_admin_cli, "p9-never-seen-workspace")
    assert result.exit_code != 0, result.output

    producer = FakeProducer()
    assert tick(producer) == 0
    assert producer.sent == []


# P10


def test_p10_resend_status_all_resends_only_the_latest_transition_of_every_workspace_with_one(
    ingest: Callable[[str, int], None],
    grant: Callable[[str, str], None],
    billing_admin_cli: Callable[..., Result],
    recorded: Callable[[str], list[Any]],
    tick: Callable[[FakeProducer], int],
) -> None:
    """P10. `billing-admin resend-status --all` makes the next tick send the latest transition of
    every workspace with a transition, and only that one. A workspace with a balance but no
    transition sends nothing. The resent ones go out in the order they were recorded."""
    two = "p10-two-transitions-workspace"
    one = "p10-one-transition-workspace"
    none = "p10-no-transition-workspace"
    ingest(two, 40)
    ingest(one, 150)
    ingest(two, 70)
    grant(none, "10")

    assert tick(FakeProducer()) == 3
    before = {w: recorded(w) for w in (two, one, none)}
    assert [len(before[w]) for w in (two, one, none)] == [2, 1, 0]
    first_publication = {str(t.uuid): t.published_at for listed in before.values() for t in listed}

    result = resend_status(billing_admin_cli, "--all")
    assert result.exit_code == 0, result.output

    latest = oldest_first([before[two][-1]], [before[one][-1]])
    producer = FakeProducer()
    assert tick(producer) == 2
    assert producer.uuids == uuids(latest)
    for sent, transition in zip(producer.sent, latest, strict=True):
        assert sent.partition_key == transition.workspace
        assert_message_is(sent.message, transition)

    after = {w: recorded(w) for w in (two, one, none)}
    assert {w: uuids(listed) for w, listed in after.items()} == {w: uuids(listed) for w, listed in before.items()}
    assert {str(t.uuid): t.published_at for listed in after.values() for t in listed} == first_publication

    further = FakeProducer()
    assert tick(further) == 0
    assert further.sent == []


# P7


RELAY_DATABASE = "credit_status_relay"


@pytest.fixture(scope="module")
def committing_engine(postgres_container: PostgresContainer) -> Iterator[Engine]:
    """An engine on a database of its own, migrated to head with a pricing policy loaded.

    For P7, whose two relays need two real connections and transactions that really commit. A
    second database in the session's container, dropped when the module finishes, as in S12.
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
        connection.execute(text(f"DROP DATABASE IF EXISTS {RELAY_DATABASE} WITH (FORCE)"))
        connection.execute(text(f"CREATE DATABASE {RELAY_DATABASE}"))

    env = dict(os.environ) | {
        "SQL_DRIVER": "postgresql+psycopg",
        "SQL_HOST": host,
        "SQL_PORT": port,
        "SQL_USER": user,
        "SQL_PASSWORD": password,
        "SQL_DATABASE": RELAY_DATABASE,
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

    engine = create_engine(f"postgresql+psycopg://{user}:{password}@{host}:{port}/{RELAY_DATABASE}")
    with Session(engine) as session:
        load_policy(session)

    try:
        yield engine
    finally:
        engine.dispose()
        with admin.connect() as connection:
            connection.execute(text(f"DROP DATABASE IF EXISTS {RELAY_DATABASE} WITH (FORCE)"))
        admin.dispose()


@dataclass
class BlockingProducer(FakeProducer):
    """A producer whose first send signals `entered` and then waits for `release`, so that its
    relay's tick is held in progress for as long as the test needs."""

    entered: threading.Event = field(default_factory=threading.Event)
    release: threading.Event = field(default_factory=threading.Event)

    def send(self, message: WorkspaceCreditStatusTransition, partition_key: str | None = None, **_: object) -> None:
        if not self.entered.is_set():
            self.entered.set()
            assert self.release.wait(timeout=30), "the test never released the blocked send"
        super().send(message, partition_key=partition_key)


def test_p7_a_tick_that_finds_another_in_progress_sends_nothing(committing_engine: Engine) -> None:
    """P7. Two relays ticking at once do not send the same transition. PostgreSQL only.

    Relay A ticks on its own connection, and its producer holds the first send until the test
    releases it, so A's tick is certainly in progress. Relay B then ticks on another connection.
    The plan says a tick that finds another relay's tick in progress sends nothing and returns
    0, so B must return 0 without waiting for A. Then A is released and sends every transition,
    and B's next tick finds nothing left. Every step is ordered by the events, so nothing depends
    on timing; a B that waits for A instead fails on the timeout rather than hanging.
    """

    def tick_on_its_own_connection(producer: FakeProducer) -> int:
        with Session(committing_engine) as session:
            return a_relay().tick(session, producer)

    # Publish whatever an earlier test in this module left behind, so the transitions below are
    # the only unpublished ones.
    tick_on_its_own_connection(FakeProducer())

    suffix = uuid4().hex[:8]
    workspaces = [f"p7-{n}-{suffix}" for n in range(3)]
    for workspace in workspaces:
        failures = consume(sessionmaker(bind=committing_engine), a_usage_message(workspace, 150))
        assert not failures.any_permanent()
        assert not failures.any_temporary()

    def read(workspace: str) -> list[Any]:
        with Session(committing_engine) as session:
            return list(models.credit_status_transitions(session, workspace))

    expected = oldest_first(*(read(w) for w in workspaces))
    assert len(expected) == 3
    assert all(t.published_at is None for t in expected)

    a = BlockingProducer()
    b = FakeProducer()
    with ThreadPoolExecutor(max_workers=2) as pool:
        a_ticking = pool.submit(tick_on_its_own_connection, a)
        try:
            assert a.entered.wait(timeout=30), "relay A never sent"

            b_ticking = pool.submit(tick_on_its_own_connection, b)
            try:
                b_sent = b_ticking.result(timeout=10)
            except FutureTimeoutError:
                pytest.fail("relay B waited for relay A's tick instead of returning")
            assert b_sent == 0
            assert b.sent == []
        finally:
            a.release.set()

        assert a_ticking.result(timeout=30) == 3

    assert a.uuids == uuids(expected)

    after = FakeProducer()
    assert tick_on_its_own_connection(after) == 0
    assert after.sent == []
    assert all(t.published_at is not None for w in workspaces for t in read(w))
