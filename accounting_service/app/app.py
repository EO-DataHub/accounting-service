import logging
import os
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from http import HTTPStatus
from typing import Annotated
from uuid import UUID

from eodhp_utils.runner import log_component_version, setup_logging
from fastapi import (
    Depends,
    FastAPI,
    HTTPException,
    Path,
    Query,
    Request,
    Response,
)
from fastapi.responses import JSONResponse

# noinspection PyPackageRequirements
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from sqlalchemy.orm import Session

from accounting_service.allowance import OverrideChange, OverrideChangeKind
from accounting_service.app.authz import MinTier, verifier
from accounting_service.app.dependencies import (
    global_data_cache,
    pricing_instant,
    require_account,
    require_hub_admin,
    require_hub_admin_actor,
    require_token,
    require_workspace,
    usage_data_cache,
)
from accounting_service.db import get_session
from accounting_service.models import (
    AllowanceOverrideChange,
    BillingEvent,
    BillingItem,
    CreditLedgerTransaction,
    DefaultAllowanceChange,
    GrantConflictError,
    NoOverrideError,
    PagingCursorNotFound,
    PricingPolicy,
    UsageRow,
    credit_standing,
    grant_credits,
    settle_credit_status,
    workspace_summaries,
)

from .models import (
    NOT_BLANK,
    AllowanceAPIResult,
    AllowanceOverrideRequest,
    BillingEventAPIResult,
    BillingItemAPIResult,
    BillingItemRateAPIResult,
    CreditBalanceAPIResult,
    DefaultAllowanceAPIResult,
    DefaultAllowanceRequest,
    GrantAPIResult,
    GrantRequest,
    LedgerQuery,
    LedgerTransactionAPIResult,
    NoQuery,
    PricingPolicyAPIResult,
    UsageQuery,
    WorkspaceSummaryAPIResult,
)

logger = logging.getLogger(__name__)

setup_logging(verbosity=1)
log_component_version("accounting-service")


root_path = os.environ.get("ROOT_PATH", "/api/")

SessionDep = Annotated[Session, Depends(get_session)]


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    """Build the token verifier now, so the API refuses to start without the settings it
    needs rather than failing every request (T24).

    dev/local_api.py replaces this lifespan, because it does not verify tokens. Anything
    else added here must be added there too.
    """
    verifier()

    yield


app = FastAPI(root_path=root_path, lifespan=lifespan)

FastAPIInstrumentor.instrument_app(app, excluded_urls="/accounting/health$")


@app.exception_handler(PagingCursorNotFound)
def handle_paging_cursor_not_found(_request: Request, exc: PagingCursorNotFound) -> JSONResponse:
    """Paging from a row that does not exist is a 404.

    Registered on the base, so it covers `after` on the usage reads and on the ledger alike.
    """

    return JSONResponse(status_code=HTTPStatus.NOT_FOUND, content={"detail": str(exc)})


@app.get("/accounting/health", include_in_schema=False)
async def get_health(response: Response) -> dict[str, str]:
    """Liveness for kubelet probes and the uptime check. Public, so it reads nothing and says nothing."""
    response.headers["Cache-Control"] = "no-store"
    return {"status": "ok"}


@app.get(
    "/workspaces/{workspace}/accounting/usage-data",
    summary="Get resource consumption data for a workspace",
    dependencies=[Depends(require_workspace(MinTier.MEMBER)), Depends(usage_data_cache)],
)
def get_workspace_usage_data(
    session: SessionDep,
    workspace: Annotated[
        str,
        Path(
            title="EO DataHub workspace name",
            description="Billing events for this workspace will be returned.",
            examples=["my-workspace"],
        ),
    ],
    query: Annotated[UsageQuery, Query()],
) -> list[BillingEventAPIResult]:
    """Returns resource consumption data for a workspace within some given time range (or all)."""

    usage: Iterator[UsageRow] = BillingEvent.find_billing_events(
        session,
        workspace=workspace,
        start=query.start,
        end=query.end,
        limit=query.limit,
        after=query.after,
        time_aggregation=query.time_aggregation,
        user=query.user,
        sku=query.sku,
        group_by=query.group_by,
    )

    return [BillingEventAPIResult.model_validate(row) for row in usage]


@app.get(
    "/workspaces/{workspace}/accounting/balance",
    summary="Get a workspace's credit balance",
    dependencies=[Depends(require_workspace(MinTier.MEMBER)), Depends(usage_data_cache)],
)
def get_workspace_balance(
    session: SessionDep,
    workspace: Annotated[
        str,
        Path(
            title="EO DataHub workspace name",
            description="The balance of this workspace will be returned.",
            examples=["my-workspace"],
        ),
    ],
) -> CreditBalanceAPIResult:
    """Returns the credits currently available to a workspace, its allowance, and its credit
    status with when it began."""
    return CreditBalanceAPIResult(
        workspace=workspace,
        balance=CreditLedgerTransaction.balance(session, workspace),
        as_of=datetime.now(UTC),
        **credit_standing(session, workspace)._asdict(),
    )


def _workspace_allowance(session: Session, workspace: str) -> AllowanceAPIResult:
    effective = AllowanceOverrideChange.effective(session, workspace)
    return AllowanceAPIResult(allowance=effective.allowance, source=effective.source)


@app.get(
    "/workspaces/{workspace}/accounting/allowance",
    summary="Get a workspace's allowance",
    dependencies=[Depends(require_workspace(MinTier.MEMBER)), Depends(usage_data_cache)],
)
def get_workspace_allowance(
    session: SessionDep,
    workspace: Annotated[
        str,
        Path(
            title="EO DataHub workspace name",
            description="The allowance of this workspace will be returned.",
            examples=["my-workspace"],
        ),
    ],
) -> AllowanceAPIResult:
    """Returns how far below zero the workspace's balance may go before it is overdrawn.

    A workspace has the default allowance unless a hub admin set an override for it.
    """
    return _workspace_allowance(session, workspace)


# The default is the same for every caller, but it is cached as briefly as a workspace read
# rather than as long as the SKUs, because a hub admin can change it at any time.
@app.get(
    "/accounting/allowance/default",
    summary="Get the default allowance",
    dependencies=[Depends(require_token), Depends(usage_data_cache)],
)
def get_default_allowance(session: SessionDep) -> DefaultAllowanceAPIResult:
    """Returns the default allowance: the allowance of every workspace with no override."""
    return DefaultAllowanceAPIResult(allowance=DefaultAllowanceChange.current(session))


# The allowance writes (stage 4). Each records the token's `sub` as its actor (A13) and settles
# credit status before it commits (ADR 0003). None is cached.

WorkspacePath = Annotated[
    str,
    Path(
        title="EO DataHub workspace name",
        description="The workspace whose allowance override changes.",
        examples=["my-workspace"],
    ),
]
ActorDep = Annotated[UUID, Depends(require_hub_admin_actor)]


@app.put("/workspaces/{workspace}/accounting/allowance", summary="Set a workspace's allowance override")
def set_workspace_allowance(
    session: SessionDep, workspace: WorkspacePath, body: AllowanceOverrideRequest, actor: ActorDep
) -> AllowanceAPIResult:
    """Sets the workspace's allowance, in place of the default. Null sets it to unlimited.

    Hub admins only. The workspace keeps this allowance until the override is removed, whatever
    happens to the default. Returns the allowance now in force.
    """
    kind = OverrideChangeKind.UNLIMITED if body.allowance is None else OverrideChangeKind.SET
    AllowanceOverrideChange.record(
        session, workspace, OverrideChange(kind=kind, allowance=body.allowance), body.reason, actor
    )
    settle_credit_status(session, [workspace])
    session.commit()

    return _workspace_allowance(session, workspace)


@app.delete(
    "/workspaces/{workspace}/accounting/allowance",
    summary="Remove a workspace's allowance override",
    responses={HTTPStatus.NOT_FOUND: {"description": "The workspace has no override to remove"}},
)
def remove_workspace_allowance(
    session: SessionDep,
    workspace: WorkspacePath,
    actor: ActorDep,
    reason: Annotated[
        str,
        Query(
            pattern=NOT_BLANK,
            description=(
                "Why the override is removed. Kept in the allowance history. A query parameter "
                "because some clients and proxies drop the body of a DELETE."
            ),
        ),
    ],
) -> AllowanceAPIResult:
    """Removes the workspace's override, so it has the default allowance again.

    Hub admins only. A workspace with no override is a 404. Returns the allowance now in force.
    """
    try:
        AllowanceOverrideChange.record(
            session, workspace, OverrideChange(kind=OverrideChangeKind.REMOVED, allowance=None), reason, actor
        )
    except NoOverrideError as e:
        raise HTTPException(status_code=HTTPStatus.NOT_FOUND, detail=str(e)) from None

    settle_credit_status(session, [workspace])
    session.commit()

    return _workspace_allowance(session, workspace)


@app.put("/accounting/allowance/default", summary="Set the default allowance")
def set_default_allowance(
    session: SessionDep, body: DefaultAllowanceRequest, actor: ActorDep
) -> DefaultAllowanceAPIResult:
    """Sets the default allowance: the allowance of every workspace with no override.

    Hub admins only. It may not be unlimited. Every workspace that follows the default is
    settled before the change commits, so any whose status it changes records a transition.
    """
    DefaultAllowanceChange.record(session, body.allowance, body.reason, actor)
    settle_credit_status(session, AllowanceOverrideChange.workspaces_following_default(session))
    session.commit()

    return DefaultAllowanceAPIResult(allowance=DefaultAllowanceChange.current(session))


@app.put(
    "/workspaces/{workspace}/accounting/grants/{grant_id}",
    summary="Grant credits to a workspace",
    status_code=HTTPStatus.CREATED,
    responses={
        HTTPStatus.OK: {"model": GrantAPIResult, "description": "The grant was already made; nothing changed."},
        HTTPStatus.FORBIDDEN: {"description": "The caller is not a hub admin."},
        HTTPStatus.CONFLICT: {"description": "The grant id already names a different ledger transaction."},
    },
)
def grant_workspace_credits(
    session: SessionDep,
    workspace: Annotated[
        str,
        Path(
            title="EO DataHub workspace name",
            description="The workspace to grant credits to.",
            examples=["my-workspace"],
        ),
    ],
    grant_id: Annotated[
        UUID,
        Path(
            title="Grant ID",
            description=(
                "Chosen by the client, so a retried request grants once. Reusing it for a different grant is a 409."
            ),
            examples=["456e15d1-d01b-4060-8b7b-85b93ecbf050"],
        ),
    ],
    body: GrantRequest,
    actor: ActorDep,
    response: Response,
) -> GrantAPIResult:
    """Grants credits to a workspace, and returns the grant with the workspace's new balance.

    Hub admins only. 201 when the grant is made. Repeating it with the same id and content is a
    200 that returns the same grant and changes nothing. The balance in a repeat's response is
    the workspace's balance now, not its balance just after the original grant.
    """
    try:
        transaction, created = grant_credits(session, grant_id, workspace, body.credits, body.reason, created_by=actor)
    except GrantConflictError as e:
        raise HTTPException(status_code=HTTPStatus.CONFLICT, detail=str(e)) from None

    if created:
        session.commit()
    else:
        response.status_code = HTTPStatus.OK

    return GrantAPIResult.of(transaction, CreditLedgerTransaction.balance(session, workspace))


@app.get(
    "/workspaces/{workspace}/accounting/ledger",
    summary="List a workspace's credit transactions",
    dependencies=[Depends(require_workspace(MinTier.MEMBER)), Depends(usage_data_cache)],
)
def get_ledger(
    session: SessionDep,
    workspace: Annotated[
        str,
        Path(
            title="EO DataHub workspace name",
            description="Credit transactions for this workspace will be returned.",
            examples=["my-workspace"],
        ),
    ],
    query: Annotated[LedgerQuery, Query()],
) -> list[LedgerTransactionAPIResult]:
    """Returns a workspace's credit transactions, newest first.

    Every movement as recorded, including reversals: this is the ledger, not a usage total.
    `?type=grant` narrows it to credits granted to the workspace.

    The usage endpoints answer a different question - what was consumed and what it cost -
    and net a correction against the charge it corrects rather than showing either (D12).
    """
    transactions = CreditLedgerTransaction.find_transactions(
        session,
        workspace=workspace,
        transaction_type=query.transaction_type,
        start=query.start,
        end=query.end,
        limit=query.limit,
        after=query.after,
    )

    return [LedgerTransactionAPIResult.of(transaction) for transaction in transactions]


@app.get(
    "/workspaces/{workspace}/accounting/ledger/{transaction}",
    summary="Explain one credit transaction",
    dependencies=[Depends(require_workspace(MinTier.MEMBER)), Depends(usage_data_cache)],
)
def get_ledger_transaction(
    session: SessionDep,
    workspace: Annotated[
        str,
        Path(
            title="EO DataHub workspace name",
            description="The workspace the transaction belongs to.",
            examples=["my-workspace"],
        ),
    ],
    transaction: Annotated[
        UUID,
        Path(
            title="Credit transaction ID",
            description="The transaction to explain.",
            examples=["456e15d1-d01b-4060-8b7b-85b93ecbf050"],
        ),
    ],
) -> LedgerTransactionAPIResult:
    """Returns one credit transaction and, for a charge, the arithmetic behind it."""
    found = CreditLedgerTransaction.find_transaction(session, transaction, workspace=workspace)

    if found is None:
        raise HTTPException(status_code=404, detail="Transaction not known")

    return LedgerTransactionAPIResult.of(found)


@app.get(
    "/accounts/{account_id}/accounting/usage-data",
    summary="Get resource consumption data for all workspaces in a billing account",
    dependencies=[Depends(require_account), Depends(usage_data_cache)],
)
def get_account_usage_data(
    session: SessionDep,
    account_id: Annotated[
        UUID,
        Path(
            title="EO DataHub account ID",
            description=(
                "Billing events for all workspaces owned by this account will be "
                + "returned. This is a UUID, as found in the 'id' fields at /api/accounts"
            ),
            examples=["4b48ebea-bdb8-4bb9-bce9-a7853ad3965d"],
        ),
    ],
    query: Annotated[UsageQuery, Query()],
) -> list[BillingEventAPIResult]:
    """Returns resource consumption data for all workspaces billed to a specified account an
    within some given time range (or all).
    """

    usage: Iterator[UsageRow] = BillingEvent.find_billing_events(
        session,
        account=account_id,
        start=query.start,
        end=query.end,
        limit=query.limit,
        after=query.after,
        time_aggregation=query.time_aggregation,
        user=query.user,
        sku=query.sku,
        group_by=query.group_by,
    )

    return [BillingEventAPIResult.model_validate(row) for row in usage]


@app.get(
    "/accounting/usage-data",
    summary="Get resource consumption data across every workspace",
    dependencies=[Depends(require_hub_admin), Depends(usage_data_cache)],
)
def get_usage_data(
    session: SessionDep,
    query: Annotated[UsageQuery, Query()],
) -> list[BillingEventAPIResult]:
    """Returns resource consumption data for every workspace, for hub admins (T23).

    The same query as the workspace and account reads with nothing selecting the workspaces.
    `?time-aggregation=day&group-by=workspace` gives one series per workspace: summing a
    series ranks the workspaces, and charting them shows where usage spikes.

    There is no workspace filter here. To drill down to one workspace, send the same
    parameters to `/workspaces/{workspace}/accounting/usage-data`.
    """

    usage: Iterator[UsageRow] = BillingEvent.find_billing_events(
        session,
        start=query.start,
        end=query.end,
        limit=query.limit,
        after=query.after,
        time_aggregation=query.time_aggregation,
        user=query.user,
        sku=query.sku,
        group_by=query.group_by,
    )

    return [BillingEventAPIResult.model_validate(row) for row in usage]


@app.get(
    "/accounting/workspaces",
    summary="List every workspace with its balance, account and category",
    dependencies=[Depends(require_hub_admin), Depends(usage_data_cache)],
)
def get_workspaces(session: SessionDep, query: Annotated[NoQuery, Query()]) -> list[WorkspaceSummaryAPIResult]:
    """Returns every workspace this service knows of, sorted by name, for hub admins (T23).

    Unlike `/accounting/usage-data`, a workspace with no usage in a period is still listed, so
    this is where an idle workspace or one about to run out shows up. The list is whole and
    unfiltered; narrowing it by balance is left to the caller.

    A workspace is known once it has sent usage, been mapped to an account, been granted
    credits, or been assigned a category.
    """
    as_of = datetime.now(UTC)

    return [WorkspaceSummaryAPIResult.of(summary, as_of) for summary in workspace_summaries(session, as_of)]


@app.get(
    "/accounting/skus",
    summary="Describe available billing items (products / stock-keeping units).",
    dependencies=[Depends(require_token), Depends(global_data_cache)],
)
def get_item_list(session: SessionDep) -> list[BillingItemAPIResult]:
    """Returns all available billing items in SKU order. Note that prices must be fetched
    separately and may vary over time.
    """
    items: Iterator[BillingItem] = BillingItem.find_billing_items(session)
    return [BillingItemAPIResult.model_validate(item) for item in items]


@app.get(
    "/accounting/skus/{sku}",
    summary="Describe a single billing item",
    dependencies=[Depends(require_token), Depends(global_data_cache)],
)
def get_item(session: SessionDep, sku: str) -> BillingItemAPIResult:
    """Returns a specific billing item based on its SKU."""
    item: BillingItem | None = BillingItem.find_billing_item(session, sku)

    if item is None:
        raise HTTPException(status_code=404, detail="SKU not known", headers={"Cache-Control": "max-age=60"})

    return BillingItemAPIResult.model_validate(item)


@app.get(
    "/accounting/prices",
    summary="Return the EO DataHub credit rates, current or at a given instant",
    dependencies=[Depends(require_token), Depends(global_data_cache)],
)
def get_prices(
    session: SessionDep, at: Annotated[datetime, Depends(pricing_instant)]
) -> list[BillingItemRateAPIResult]:
    """Returns the credits charged per unit for every SKU, in SKU order. The unit is defined
    in the billing item the rate relates to.

    A hub admin may pass `at` to read the rates that priced usage at some other instant. It
    resolves exactly as it does on `/accounting/pricing-policy`, which serves the same rates
    with the multipliers and the default category beside them; each row here reports the
    `valid_from` and `policy_version` it came from, so the answer says which policy gave it.
    """
    policy = PricingPolicy.resolve(session, at)

    if policy is None:
        return []

    return sorted(
        (
            BillingItemRateAPIResult(
                sku=rate.item.sku,
                credits_per_unit=rate.credits_per_unit,
                valid_from=policy.valid_from,
                policy_version=policy.version,
            )
            for rate in policy.rates
        ),
        key=lambda rate: rate.sku,
    )


@app.get(
    "/accounting/pricing-policy",
    summary="Return the pricing policy in force, or the one in force at a given instant",
    dependencies=[Depends(require_token), Depends(global_data_cache)],
)
def get_pricing_policy(
    session: SessionDep, at: Annotated[datetime, Depends(pricing_instant)]
) -> PricingPolicyAPIResult:
    """Returns the whole rate card that prices usage now: every SKU's credits per unit and
    every category multiplier.

    `/accounting/prices` serves the same rates one row per SKU, without the multipliers or the
    default category.

    A hub admin may pass `at` to read the policy that priced usage at some other instant. Two
    things follow from resolution (D10) rather than from this endpoint: an instant before
    every policy is priced by the earliest one rather than being a 404, and an instant in the
    future answers from the policies configured so far. Neither answer is immutable - a
    backdated policy configured tomorrow changes what priced usage yesterday - so this is
    cached for as briefly as the read of the policy in force.
    """
    policy = PricingPolicy.resolve(session, at)

    if policy is None:
        raise HTTPException(
            status_code=404,
            detail="No pricing policy has been configured",
            headers={"Cache-Control": "max-age=60"},
        )

    return PricingPolicyAPIResult.of(policy)
