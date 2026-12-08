"""The pure credit status rule, `credit_status(balance, allowance)`, T16 stage 3.

From the Behaviour table in docs/plans/credit-status-transitions.md:

| Balance | Status |
|---|---|
| `balance >= 0` | `in_credit` |
| `-allowance <= balance < 0` | `in_allowance` |
| `balance < -allowance` | `overdrawn` |

`None` as the allowance means unlimited: never overdrawn, and any negative balance is in
allowance. With a zero allowance a workspace is never in allowance.

The function is looked up when a test calls it, so that until `accounting_service.credit_status`
exists these tests fail one by one rather than breaking collection of the fast suite.
"""

import importlib
from decimal import Decimal

import pytest

IN_CREDIT = "in_credit"
IN_ALLOWANCE = "in_allowance"
OVERDRAWN = "overdrawn"


def credit_status(balance: Decimal, allowance: Decimal | None) -> object:
    module = importlib.import_module("accounting_service.credit_status")
    return module.credit_status(balance, allowance)


@pytest.mark.parametrize(
    ("balance", "allowance", "expected"),
    [
        pytest.param("0", "100", IN_CREDIT, id="exactly-zero-is-in-credit"),
        pytest.param("0.000000001", "100", IN_CREDIT, id="just-above-zero"),
        pytest.param("5000", "100", IN_CREDIT, id="well-above-zero"),
        pytest.param("-0.000000001", "100", IN_ALLOWANCE, id="just-below-zero"),
        pytest.param("-1", "100", IN_ALLOWANCE, id="one-below-zero"),
        pytest.param("-100", "100", IN_ALLOWANCE, id="exactly-minus-the-allowance-is-in-allowance"),
        pytest.param("-100.000000001", "100", OVERDRAWN, id="just-past-the-allowance"),
        pytest.param("-101", "100", OVERDRAWN, id="one-past-the-allowance"),
        pytest.param("-1203.000000417", "250.5", OVERDRAWN, id="unrounded-past-a-fractional-allowance"),
        pytest.param("-250.5", "250.5", IN_ALLOWANCE, id="exactly-minus-a-fractional-allowance"),
    ],
)
def test_the_status_follows_from_the_balance_and_the_allowance(balance: str, allowance: str, expected: str) -> None:
    """Behaviour table. At exactly 0 a workspace is in credit; at exactly `-allowance` it is in
    allowance."""
    assert credit_status(Decimal(balance), Decimal(allowance)) == expected


@pytest.mark.parametrize(
    ("balance", "expected"),
    [
        pytest.param("0", IN_CREDIT, id="zero"),
        pytest.param("10", IN_CREDIT, id="positive"),
        pytest.param("-0.000000001", OVERDRAWN, id="just-below-zero"),
        pytest.param("-1", OVERDRAWN, id="negative"),
    ],
)
def test_with_a_zero_allowance_a_workspace_is_never_in_allowance(balance: str, expected: str) -> None:
    """Behaviour. With a zero allowance, a workspace is never in allowance."""
    assert credit_status(Decimal(balance), Decimal(0)) == expected


@pytest.mark.parametrize(
    ("balance", "expected"),
    [
        pytest.param("0", IN_CREDIT, id="zero"),
        pytest.param("10", IN_CREDIT, id="positive"),
        pytest.param("-1", IN_ALLOWANCE, id="negative"),
        pytest.param("-1000000000000", IN_ALLOWANCE, id="hugely-negative"),
    ],
)
def test_with_an_unlimited_allowance_a_workspace_is_never_overdrawn(balance: str, expected: str) -> None:
    """Behaviour. `None` means unlimited. With an unlimited allowance, a workspace is never
    overdrawn, and any negative balance is in allowance."""
    assert credit_status(Decimal(balance), None) == expected


@pytest.mark.parametrize("allowance", [Decimal(0), Decimal(100), None], ids=["zero", "default", "unlimited"])
def test_a_balance_of_zero_or_more_is_in_credit_whatever_the_allowance(allowance: Decimal | None) -> None:
    """S8. A balance of zero or more is in credit, whatever the allowance."""
    assert credit_status(Decimal(0), allowance) == IN_CREDIT
    assert credit_status(Decimal("0.5"), allowance) == IN_CREDIT
