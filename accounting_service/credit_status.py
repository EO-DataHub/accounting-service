"""The credit status rule: where a workspace's balance stands against zero and its allowance.

Zero is the warning point and the allowance is the buffer (eodhp-sparkgeo-pm#219).
"""

from decimal import Decimal
from enum import StrEnum


class CreditStatus(StrEnum):
    """A workspace's credit status. The values are the message contract's spelling."""

    IN_CREDIT = "in_credit"
    IN_ALLOWANCE = "in_allowance"
    OVERDRAWN = "overdrawn"


# A workspace with no recorded transition is in credit (plan, Behaviour).
INITIAL_STATUS = CreditStatus.IN_CREDIT


def credit_status(balance: Decimal, allowance: Decimal | None) -> CreditStatus:
    """The status for a balance and an allowance. An allowance of None is unlimited.

    At exactly 0 a workspace is in credit, and at exactly -allowance it is in allowance. With an
    unlimited allowance a workspace is never overdrawn. With a zero allowance it is never in
    allowance, because no balance is both below zero and at or above it.
    """
    if balance >= 0:
        return CreditStatus.IN_CREDIT

    if allowance is None or balance >= -allowance:
        return CreditStatus.IN_ALLOWANCE

    return CreditStatus.OVERDRAWN
