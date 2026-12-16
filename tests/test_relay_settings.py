"""Acceptance tests for T16 stage 6: the relay's settings (P8).

From docs/plans/credit-status-transitions.md. `TRANSITION_RELAY_INTERVAL` is the seconds between
relay ticks, default 5. `PULSAR_TOPIC_CREDIT_STATUS_TRANSITIONS` is the topic the relay sends to,
default `workspace-credit-status-transitions`. Both are fields on `Settings`.

Only the settings are tested. The ingester's timer thread, which reads the interval, is not.

Each test builds `Settings` with no env file, so a developer's `.env` cannot change the outcome,
and removes the variable from the environment unless it is setting it.
"""

import pytest

from accounting_service.settings import Settings

INTERVAL = "TRANSITION_RELAY_INTERVAL"
TOPIC = "PULSAR_TOPIC_CREDIT_STATUS_TRANSITIONS"


def settings() -> Settings:
    return Settings(_env_file=None)  # pyright: ignore[reportCallIssue]


def test_p8_the_relay_interval_defaults_to_5_seconds(monkeypatch: pytest.MonkeyPatch) -> None:
    """P8. The relay interval comes from `TRANSITION_RELAY_INTERVAL`, default 5 seconds."""
    monkeypatch.delenv(INTERVAL, raising=False)

    assert settings().TRANSITION_RELAY_INTERVAL == 5


def test_p8_the_relay_interval_is_read_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """P8. `TRANSITION_RELAY_INTERVAL` in the environment overrides the default."""
    monkeypatch.setenv(INTERVAL, "12")

    assert settings().TRANSITION_RELAY_INTERVAL == 12


def test_p8_the_transitions_topic_defaults_to_workspace_credit_status_transitions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The message contract's topic: `workspace-credit-status-transitions` by default."""
    monkeypatch.delenv(TOPIC, raising=False)

    assert settings().PULSAR_TOPIC_CREDIT_STATUS_TRANSITIONS == "workspace-credit-status-transitions"


def test_p8_the_transitions_topic_is_read_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """The message contract's topic is set by `PULSAR_TOPIC_CREDIT_STATUS_TRANSITIONS`."""
    monkeypatch.setenv(TOPIC, "persistent://public/default/other-transitions")

    assert settings().PULSAR_TOPIC_CREDIT_STATUS_TRANSITIONS == "persistent://public/default/other-transitions"
