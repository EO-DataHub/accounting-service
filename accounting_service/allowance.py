"""The allowance rules: which allowance is in force for a workspace.

A workspace's allowance is its override if a hub_admin set one, and otherwise the default
allowance (ADR 0001). The history of both is append-only, so the override in force is the
latest change to it, and a change can remove the override as well as set it.
"""

from decimal import Decimal
from enum import StrEnum
from typing import Self

from pydantic import BaseModel, ConfigDict, model_validator


class OverrideChangeKind(StrEnum):
    """What one change to a workspace's allowance override did.

    `unlimited` and `removed` both carry no amount, so the kind, not a null allowance, tells
    them apart (plan, stage 2).
    """

    SET = "set"
    UNLIMITED = "unlimited"
    REMOVED = "removed"


class AllowanceSource(StrEnum):
    """Where a workspace's allowance comes from."""

    DEFAULT = "default"
    OVERRIDE = "override"


class OverrideChange(BaseModel):
    """The part of an override change that decides the allowance: what it did, and to what."""

    model_config = ConfigDict(frozen=True)

    kind: OverrideChangeKind
    allowance: Decimal | None

    @model_validator(mode="after")
    def _amount_matches_kind(self) -> Self:
        if (self.kind == OverrideChangeKind.SET) != (self.allowance is not None):
            raise ValueError(f"an override change of kind {self.kind} cannot have allowance {self.allowance}")
        if self.allowance is not None and self.allowance < 0:
            raise ValueError(f"an allowance is never negative, not {self.allowance}")

        return self


class EffectiveAllowance(BaseModel):
    """The allowance in force for a workspace. `allowance` is None when it is unlimited."""

    model_config = ConfigDict(frozen=True)

    allowance: Decimal | None
    source: AllowanceSource


def effective_allowance(default: Decimal, latest_override: OverrideChange | None) -> EffectiveAllowance:
    """The allowance in force, given the default and the workspace's latest override change.

    An override equal to the default is still an override (A4). A removal hands the workspace
    back to the default, so a later change to the default reaches it (A3).
    """
    if latest_override is None or latest_override.kind == OverrideChangeKind.REMOVED:
        return EffectiveAllowance(allowance=default, source=AllowanceSource.DEFAULT)

    return EffectiveAllowance(allowance=latest_override.allowance, source=AllowanceSource.OVERRIDE)
