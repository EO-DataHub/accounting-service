"""The allowance rules in accounting_service.allowance, with no database.

The acceptance tests for the reads are in tests/integration/test_allowance.py.
"""

from decimal import Decimal

import pytest
from pydantic import ValidationError

from accounting_service.allowance import (
    AllowanceSource,
    EffectiveAllowance,
    OverrideChange,
    OverrideChangeKind,
    effective_allowance,
)

DEFAULT = Decimal(100)


def test_no_override_gives_the_default() -> None:
    assert effective_allowance(DEFAULT, None) == EffectiveAllowance(allowance=DEFAULT, source=AllowanceSource.DEFAULT)


def test_a_set_override_replaces_the_default() -> None:
    override = OverrideChange(kind=OverrideChangeKind.SET, allowance=Decimal(250))

    assert effective_allowance(DEFAULT, override) == EffectiveAllowance(
        allowance=Decimal(250), source=AllowanceSource.OVERRIDE
    )


def test_an_override_equal_to_the_default_is_still_an_override() -> None:
    override = OverrideChange(kind=OverrideChangeKind.SET, allowance=DEFAULT)

    assert effective_allowance(DEFAULT, override).source == AllowanceSource.OVERRIDE


def test_a_zero_override_is_an_override_of_zero() -> None:
    override = OverrideChange(kind=OverrideChangeKind.SET, allowance=Decimal(0))

    assert effective_allowance(DEFAULT, override) == EffectiveAllowance(
        allowance=Decimal(0), source=AllowanceSource.OVERRIDE
    )


def test_an_unlimited_override_has_no_amount() -> None:
    override = OverrideChange(kind=OverrideChangeKind.UNLIMITED, allowance=None)

    assert effective_allowance(DEFAULT, override) == EffectiveAllowance(
        allowance=None, source=AllowanceSource.OVERRIDE
    )


def test_a_removal_hands_the_workspace_back_to_the_default() -> None:
    override = OverrideChange(kind=OverrideChangeKind.REMOVED, allowance=None)

    assert effective_allowance(DEFAULT, override) == EffectiveAllowance(
        allowance=DEFAULT, source=AllowanceSource.DEFAULT
    )


@pytest.mark.parametrize(
    ("kind", "allowance"),
    [
        pytest.param(OverrideChangeKind.SET, None, id="set-without-an-amount"),
        pytest.param(OverrideChangeKind.UNLIMITED, Decimal(5), id="unlimited-with-an-amount"),
        pytest.param(OverrideChangeKind.REMOVED, Decimal(5), id="removed-with-an-amount"),
        pytest.param(OverrideChangeKind.SET, Decimal(-1), id="negative"),
    ],
)
def test_an_override_change_refuses_an_amount_that_does_not_fit_its_kind(
    kind: OverrideChangeKind, allowance: Decimal | None
) -> None:
    with pytest.raises(ValidationError):
        OverrideChange(kind=kind, allowance=allowance)
