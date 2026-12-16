---
title: Overdrawn workspaces and credit status transitions
status: done
completed: 2026-12-16, in accounting-service PRs #82 to #87, #90 and #91, and eodhp-utils v0.1.16
task: T16, re-scoped
author: John Donovan
date: 2026-10-28
amended: 2026-12-07, three credit statuses and `previous_status` (eodhp-sparkgeo-pm#219)
related:
  - ../../GLOSSARY.md
  - ../adr/0001-allowance-is-platform-credit-not-owner-budget.md
  - ../adr/0002-credit-status-transitions-via-outbox.md
  - ../adr/0003-explicit-settle-call.md
---

# Overdrawn workspaces and credit status transitions

`accounting-service` announces on Pulsar each time a workspace's credit status changes: when its
balance goes below zero, when it goes past its allowance, and when it comes back. Another
developer builds the consumer that tells users. This plan covers the announcement, the allowance
that defines "overdrawn", and the message contract the consumer builds against.

The terms *balance*, *allowance*, *default allowance*, *allowance override*, *credit status*, *in
credit*, *in allowance*, *overdrawn*, *credit status transition*, *suspended* and *budget* have
one meaning each, defined in
[`GLOSSARY.md`](../../GLOSSARY.md). This plan uses them in that meaning only.

## Goal

A workspace may spend below zero, down to its allowance. When its balance goes below zero, the
people responsible for it should hear about it, so that they can top up while the allowance
still covers them. When it goes past the allowance, they should hear again. When a grant, a
reversal or a raised allowance brings it back, they should hear that too. Nothing is blocked
(D4).

Zero is the warning point and the allowance is the buffer. With the two statuses this plan first
had, the first thing a user heard was that the workspace was overdrawn, and once suspension (#247)
is live, that would be too late to top up.

## Behaviour

- Every workspace has an allowance: an override if a `hub_admin` set one, or else the default
  allowance. The default is 100 at release.
- An override may be unlimited. The default may not.
- A workspace's credit status follows from its balance and its allowance:

  | Balance | Status |
  |---|---|
  | `balance >= 0` | `in_credit` |
  | `-allowance <= balance < 0` | `in_allowance` |
  | `balance < -allowance` | `overdrawn` |

  At exactly 0 a workspace is in credit. At exactly `-allowance` it is in allowance. With an
  unlimited allowance, a workspace is never overdrawn, and any negative balance is in allowance.
  With a zero allowance, a workspace is never in allowance. A workspace with no recorded
  transition is in credit.
- The status is worked out again whenever the balance or the allowance changes. If it differs
  from the last recorded status, the service records a transition and publishes it.
- Members of a workspace can read its effective allowance. Only a `hub_admin` can change an
  allowance, and every change needs a reason.
- In the front end, a `hub_admin` sets or removes an override from a row action on the hub-admin
  workspaces page, which asks for the reason. The default is set on the same page.

## Message contract

This section is the interface the consumer is built against. The plan owner decides any change
to it, and tells the consumer's developer.

**Topic:** `workspace-credit-status-transitions` by default, set by
`PULSAR_TOPIC_CREDIT_STATUS_TRANSITIONS`. **Message key:** the
workspace name.
**Class:** `WorkspaceCreditStatusTransition` in `eodhp_utils/pulsar/messages.py`, a
`pulsar.schema.Record` sent with a `JsonSchema`, like the other classes there.

| Field | Type | Value |
|---|---|---|
| `uuid` | string | The transition's ID. The same transition always has the same ID |
| `workspace` | string | The workspace name |
| `status` | string | The status the workspace entered: `in_credit`, `in_allowance` or `overdrawn` |
| `previous_status` | string | The status the workspace left. Never null: for a workspace's first transition it is `in_credit`, because a workspace with no transition is in credit |
| `balance` | string | The balance at the transition, as a decimal string, unrounded, for example `"-1203.000000417"` |
| `allowance` | string or null | The allowance in force at the transition, as a non-negative decimal string. `null` when the allowance is unlimited |
| `at` | string | When the service recorded the transition, ISO 8601 in UTC |

Guarantees:

- **At least once.** A message can arrive more than once. Deduplicate on `uuid`. A consumer marks
  a `uuid` as seen only after it acts on the message, so a message it ignored is not seen.
- **Ordered per workspace.** The messages for one workspace arrive in the order the service
  recorded them. There is no order across workspaces.
- **Each message is a change.** A message's `status` differs from its `previous_status`. For
  one workspace, each message's `previous_status` is the `status` of the message before it. A
  consumer can therefore tell "just went below zero" (`in_credit` to `in_allowance`) from
  "partly topped up" (`overdrawn` to `in_allowance`) without keeping its own state.
- **A status can be skipped.** One write can cross both lines. A large debit can take a workspace
  from `in_credit` to `overdrawn`, and a large grant can take it from `overdrawn` to `in_credit`.
  With a zero allowance, `in_allowance` never occurs.
- **More statuses may follow.** A later release may add a value. A warn-at threshold above zero
  is not one of them: that belongs to the future budget feature (ADR 0001). A consumer ignores a
  message whose `status` it does not recognise, and logs it at error level, because it means this
  service and the consumer are out of sync. It treats a `previous_status` it does not recognise
  the same way. When the consumer is updated, `billing-admin resend-status` sends the current
  status again, with its original `uuid`.
- **State, not event.** The latest message for a workspace is its current status. A consumer
  that restarts can rebuild its state from the latest message per workspace.
- **Facts only.** The message names no recipients. Who to tell, and how, belongs to the
  consumer (D9). This service holds no user identities.
- **Latency.** A transition reaches the topic within one relay interval of its commit (5 seconds
  by default), as long as the ingester is running.

`balance` and `allowance` are strings because credits are not rounded (D8). A float would
change the last digits.

## Interfaces the tests drive

The test agent writes tests from this plan alone, so this plan names the entry points. The names
are proposals. A change to a name is a change to this plan.

| Entry point | Kind | Purpose |
|---|---|---|
| `GET /workspaces/{workspace}/accounting/allowance` | HTTP | `{allowance, source}`. `source` is `default` or `override`. `allowance` is an exact decimal string, like `balance`, or `null` when unlimited. A workspace the service has never seen has the default. Any member |
| `PUT /workspaces/{workspace}/accounting/allowance` | HTTP | Body `{allowance, reason}`. Sets an override. `allowance` is an exact decimal string, or `null` to set it to unlimited. Returns the new `{allowance, source}`, as the `GET` does. `hub_admin` |
| `DELETE /workspaces/{workspace}/accounting/allowance?reason=...` | HTTP | Removes the override. The reason is a query parameter, because some clients and proxies drop the body of a `DELETE`. Returns the workspace's `{allowance, source}` after the removal. A workspace with no override is a 404, and nothing is recorded. `hub_admin` |
| `GET /accounting/allowance/default` | HTTP | `{allowance}`. Any valid token |
| `PUT /accounting/allowance/default` | HTTP | Body `{allowance, reason}`. `allowance` is an exact decimal string and may not be `null`. Returns the new `{allowance}`. `hub_admin` |
| `billing-admin set-allowance WORKSPACE AMOUNT --reason` | CLI | Sets an override. `AMOUNT` may be `unlimited`. `--default` in place of a workspace sets the default, which may not be `unlimited`. `--by UUID` names the `hub_admin` responsible, as for `grant`. Without it the change has no actor |
| `billing-admin clear-allowance WORKSPACE --reason` | CLI | Removes an override. An error if the workspace has none, and nothing is recorded. `--by` as for `set-allowance` |
| `billing-admin allowance WORKSPACE` | CLI | Prints the effective allowance and every change, newest first, with actor, time and reason. `--default` for the default |
| `billing-admin settle` | CLI | Works out every known workspace's status. Prints the transitions it would record. Writes only with `--commit` |
| `billing-admin credit-status WORKSPACE` | CLI | Prints the workspace's transitions, newest first, with `previous_status`, `status`, `balance`, `allowance` and `published_at`. An unpublished transition shows `unpublished`. A workspace with no transition prints that it has none and exits 0. A printer over `credit_status_transitions` |
| `settle_credit_status(session, workspaces)` | Python | In `accounting_service.models`. Records any transitions for the given workspace names. Does not commit (ADR 0003) |
| `credit_status_transitions(session, workspace)` | Python | In `accounting_service.models`. The workspace's recorded transitions, oldest first. Each carries the message contract's fields (`uuid`, `workspace`, `status`, `previous_status`, `balance`, `allowance`, `at`), with `balance` and `allowance` as `Decimal` and `allowance` `None` when unlimited, plus `published_at`, `None` until the relay sends it. Tests assert on this rather than on the command's text |
| `credit_status(balance, allowance)` | Python | In `accounting_service.credit_status`. The pure rule in Behaviour: the status for a balance and an allowance, `None` meaning unlimited |
| `TransitionRelay.tick(session, producer)` | Python | In `accounting_service.relay`. Sends unpublished transitions, and any whose resend was requested, oldest first, and marks them published. Commits before it returns, and returns how many it sent. `producer` is a `pulsar.Producer` made with `JsonSchema(WorkspaceCreditStatusTransition)`: the relay calls `producer.send(message, partition_key=workspace)`, and a send that raises has failed. A tick that finds another relay's tick in progress sends nothing and returns 0. The ingester calls it on a timer |
| `TRANSITION_RELAY_INTERVAL` | Setting | Seconds between relay ticks. Default 5 |
| `PULSAR_TOPIC_CREDIT_STATUS_TRANSITIONS` | Setting | The topic the relay sends to. Default `workspace-credit-status-transitions`. One topic, not a list, because a producer has one destination |
| `billing-admin resend-status WORKSPACE` | CLI | Sends the workspace's latest transition again through the relay. `--all` in place of a workspace does it for every workspace with a transition |
| `GET /workspaces/{workspace}/accounting/balance` | HTTP | Adds `allowance`, `allowance_source`, `status` and `status_since` to the existing response. Any member |
| `GET /accounting/workspaces` | HTTP | Adds the same four fields to every row of the estate list from PR #67. `hub_admin` |

## Acceptance criteria

Each criterion is a behaviour a test can check. "Refused" means the status the service returns
for other authorisation failures, which is 401 today.

### Allowance

- **A1.** A workspace with no override reports the default allowance with `source: default`.
- **A2.** After a `hub_admin` sets an override, the workspace reports that value with `source:
  override`.
- **A3.** After the override is removed, the workspace reports the default with `source:
  default`. A later change to the default reaches it.
- **A4.** An override equal to the current default still reports `source: override`, and a
  later change to the default does not reach it.
- **A5.** A negative allowance is a 422 on any write, and nothing is recorded.
- **A6.** A write without a `reason`, or with an empty one, is a 422, and nothing is recorded.
- **A7.** A workspace owner, a workspace admin or a plain member who tries to set or remove an
  allowance is refused. A member can read their workspace's allowance. A non-member is refused.
- **A8.** Any valid token can read the default. Only a `hub_admin` can set it.
- **A9.** On a newly migrated database the default allowance is 100.
- **A10.** `billing-admin allowance` lists every set and removal for the workspace, including
  the ones that a later change replaced, each with its actor, time and reason.
- **A11.** A `hub_admin` can set an override to unlimited. The workspace then reports `allowance:
  null` with `source: override`, and a later change to the default does not reach it.
- **A12.** An unlimited default is a 422 on the HTTP write and an error from the CLI, and nothing
  is recorded.
- **A13.** An allowance change made over HTTP records the token's `sub` as its actor. A token
  whose `sub` is missing or is not a UUID is refused, and nothing is recorded. A change made
  with the CLI records the `--by` UUID as its actor, or no actor without `--by`.
- **A14.** Removing the override of a workspace that has none is a 404 over HTTP and an error
  from the CLI, and nothing is recorded.

### Status

- **S1.** A debit that takes a workspace from in credit to below zero, but not past its
  allowance, records one transition to `in_allowance`. A later debit that takes it past its
  allowance records one transition to `overdrawn`. Each transition carries the balance after the
  debit and the allowance in force.
- **S2.** A workspace whose balance is exactly 0 is in credit. One more credit of debit makes it
  in allowance. A workspace whose balance is exactly `-allowance` is in allowance. One more
  credit of debit makes it overdrawn.
- **S3.** More debits that leave the status unchanged record no transition, whether the
  workspace is in allowance or overdrawn.
- **S4.** A grant that brings an overdrawn workspace back within its allowance, but leaves it
  below zero, records one transition to `in_allowance`. A grant that brings an overdrawn or
  in-allowance workspace to zero or more records one transition to `in_credit`. A grant that
  leaves the status unchanged records nothing.
- **S5.** Raising an overdrawn workspace's override until it is within the allowance records a
  transition to `in_allowance`. Lowering an in-allowance workspace's override until it is past
  the allowance records a transition to `overdrawn`. An allowance change never moves a workspace
  to or from `in_credit`, because `in_credit` depends on the balance alone.
- **S6.** Removing an override records a transition if the default gives a different status.
- **S7.** A change to the default records a transition for every workspace without an override
  whose status changes, and none for workspaces with an override.
- **S8.** A negative balance within the allowance is in allowance, not overdrawn. A balance of
  zero or more is in credit, whatever the allowance.
- **S9.** If the transaction that wrote a debit, grant or allowance change rolls back, no
  transition is recorded.
- **S10.** Every writer settles. Each of these, taking a workspace across zero or across its
  allowance, records a transition: an ingested billing event, `billing-admin grant`,
  `billing-admin recharge`, the allowance endpoints and the allowance commands. The allowance
  writers can only cross the allowance (S5).
- **S11.** `billing-admin recharge` records at most one transition per workspace per committed
  batch, even when the batch holds many debits for that workspace. The transition goes from the
  status before the batch to the status after it, even if the batch crossed more than one line.
  Each batch settles before it commits (ADR 0003), so a run that stops part-way leaves no
  committed debit unannounced. A run of several batches can therefore record several
  transitions for one workspace, one per batch at most.
- **S12.** Two concurrent transactions on one workspace, which together take it across zero or
  across its allowance, record exactly one transition. *PostgreSQL only: an integration test.*
- **S13.** `billing-admin credit-status` lists every transition recorded for the workspace,
  newest first, with its previous status, its status, its balance and allowance, and whether and
  when it was published. `credit_status_transitions` returns the same transitions, oldest
  first.
- **S14.** A workspace with an unlimited override records no transition to `overdrawn`, whatever
  its balance. Below zero it is in allowance. Setting an overdrawn workspace's override to
  unlimited records a transition to `in_allowance` with `allowance: null`.
- **S15.** A transition records the status it left as `previous_status`. A workspace's first
  transition has `previous_status: in_credit`. Each later one has the `status` of the transition
  before it.
- **S16.** One debit that takes an in-credit workspace past its allowance records one transition,
  from `in_credit` to `overdrawn`, and none to `in_allowance`. One grant that takes an overdrawn
  workspace to zero or more records one transition, from `overdrawn` to `in_credit`.

### Publication

- **P1.** A relay tick sends every unpublished transition and marks each one published.
- **P2.** A relay tick sends the transitions in the order they were recorded, with the workspace
  name as the message key.
- **P3.** A published message has exactly the fields in the message contract, including
  `previous_status`. `balance` and `allowance` keep every digit of the stored value.
- **P4.** A transition already marked published is not sent again by a later tick.
- **P5.** If a send fails, that transition stays unpublished and no later transition is sent in
  the same tick. The next tick sends it first. The failure is logged at error level.
- **P6.** Transitions recorded by the API and by `billing-admin` are sent by the ingester's relay.
- **P7.** Two relays ticking at once do not send the same transition. *PostgreSQL only: an
  integration test.*
- **P8.** The relay interval comes from `TRANSITION_RELAY_INTERVAL`, default 5 seconds.
- **P9.** `billing-admin resend-status WORKSPACE` makes the next relay tick send that
  workspace's latest transition again, with the same `uuid` and fields, `previous_status`
  included. It records no new
  transition, and `billing-admin credit-status` still shows when the transition was first
  published. For a workspace with no transition, the command fails and nothing is sent.
- **P10.** `billing-admin resend-status --all` does the same for every workspace with a
  transition, and sends only the latest transition of each.

### Reads for the pages

The hub-admin workspaces page shows every workspace's allowance and status. The workspace pages
show the same for one workspace, and a later suspension banner (#247) reads them too.

- **R1.** The balance response carries `allowance` and `allowance_source`, equal to what the
  allowance read returns for the same workspace, with `allowance: null` when unlimited.
- **R2.** The balance response carries `status`, the status of the workspace's latest
  transition, or `in_credit` if it has none.
- **R3.** The balance response carries `status_since`, the `at` of the latest transition, or
  `null` if the workspace has none.
- **R4.** Every row of `GET /accounting/workspaces` carries the same four fields with the same
  values as the balance response for that workspace. The list is still one query for the estate,
  not one per workspace.

### Go-live

- **G1.** `billing-admin settle` without `--commit` prints the transitions it would record and
  records nothing.
- **G2.** `billing-admin settle --commit` records them. A second run records nothing.
- **G3.** `billing-admin settle` covers every workspace that `billing-admin workspaces` lists.

## Stages

Each stage ends in its own commit and is complete when its criteria pass and `make check` is
clean.

1. **Message contract.** Add `WorkspaceCreditStatusTransition` and its `get_fake()` to
   `eodhp-utils`, and release it as 0.1.16. Raise this service's `eodhp-utils` version to it.
   The dependency change needs the owner's agreement first (CLAUDE.md). Share this stage's pull
   request with the consumer's developer, who builds against it. *Criteria: P3, checked against
   the class.* Amended 2026-12-09: this stage no longer waits for the `eodhp-utils-0.1.16`
   branch, which is stale and whose developer has no time for it now. It branches off
   `eodhp-utils` main and takes the next tag. That branch's configurable topics and token auth
   merge later, and its developer resolves the conflicts then. Stage 6 therefore reads its
   topic from its own setting and does not depend on that branch. Done 2026-12-09: the class is
   in `eodhp-utils` v0.1.16, and this service now pins that tag.
2. **Allowance.** History table, a migration that seeds a default of 100, effective-allowance
   resolution as a pure function, the reads, and `billing-admin allowance`. A removed override
   and an unlimited override are different rows in the history, so a null allowance cannot mark
   both. The seed is an ordinary row in the default's history, with no actor, so `billing-admin
   allowance --default` lists it as the first change. Done 2026-12-08, except the A10 tests,
   which need the stage 4 writes and stay skipped until then. Stage 4 also decides what
   identifies the actor of a write. *Criteria: A1, A9, A10, and the read halves of A7 and A8.*
3. **Credit status.** Transition table with `previous_status` and `published_at`,
   `settle_credit_status` with the per-workspace advisory lock, and the covering index
   `(workspace, recorded_at) INCLUDE (credits)` on the ledger. Call it from the ingester, `grant`
   and `recharge`. Add `credit_status_transitions` and `billing-admin credit-status`. The pure
   rule goes in `accounting_service/credit_status.py`, and the session code in `models.py`
   beside the tables, as CLAUDE.md lays out. *Criteria: S1–S4, S8–S13, S15, S16.* Done
   2026-12-08, except S8 under an override, whose tests need the stage 4 writes and stay
   skipped until then. A transition carries the balance at the crossing: when two concurrent
   writes cross a line, the transition shows the balance after the one that crossed it, not
   after both (S12).
4. **Allowance writes.** The `PUT` and `DELETE` endpoints, `set-allowance` and `clear-allowance`.
   Each settles before commit, and a change to the default settles every workspace without an
   override. "Every workspace" is the set `billing-admin workspaces` lists, as for G3.
   Decided 2026-12-09: the actor of an HTTP write is the token's `sub`, the Keycloak user ID.
   The CLI takes an optional `--by`, as `grant` and `set-category` do (A13). Removing an
   override that does not exist is refused, so a mistyped workspace name is noticed (A14).
   *Criteria: A2–A8, A10–A14, S5–S7, S14, the allowance half of S10.* Done 2026-12-09. The A10
   and S8 tests that stages 2 and 3 skipped now run.
5. **Reads for the pages.** The four fields on the balance response and on `GET
   /accounting/workspaces`. Starts after PR #67 merges. *Criteria: R1–R4.* Done 2026-12-09.
6. **Relay.** `TransitionRelay`, the ingester timer, the producer configuration, the two
   settings and `billing-admin resend-status`. *Criteria: P1–P10.* Decided 2026-12-16: the
   relay runs on a thread in the ingester, with a producer made from the runner's shared Pulsar
   client, so `eodhp-utils` does not change. A resend is a request recorded on the transition
   row and cleared when the relay sends it, so `published_at` keeps the first publication (P9).
   Ticks are serialised by one advisory lock, taken without waiting, so two relays cannot
   interleave and break the order within a workspace (P7). Done 2026-12-16, except the timer
   thread itself, which no test drives: the tests call `tick` directly.
7. **Go-live sweep.** `billing-admin settle`. *Criteria: G1–G3.* Done 2026-12-16. The dry
   run settles and then rolls back, so it reports exactly what `--commit` would record.
8. **Documentation.** Update the eodhp-guide design docs: amend D4, D5 and D9, replace
   `workspace_budget` and `budget_breach_notification` in the schema doc, record in D4 that a
   future block reads status over HTTP rather than from Pulsar, set T16's status in
   the scoping doc, and update `pending-backend-endpoints.md`. Add the setting and topic to the
   README, and mark this plan done. Done 2026-12-16.

## Out of scope

- **The consumer:** recipients, email, in-app banners. That is the other developer's work.
- **The budget:** owner-set spending targets, warn-at thresholds, per-user thresholds and the
  alerts toggle. ADR 0001 defers them under that name. Going below zero is announced, as
  `in_allowance`. A warning at some point above zero is not. Until the budget feature exists, a
  "near limit" marker on the hub-admin page is worked out by the page from `balance` and
  `allowance`, and nothing is announced for it.
- **Suspending a workspace** when it is overdrawn. That is #247 in eodhp-sparkgeo-pm. Its design
  has OPAL poll an internal endpoint, `GET /internal/suspended-workspaces`, rather than consume
  the topic. The endpoint reads the latest transition per workspace from the table this plan
  builds. Pulsar carries notifications (#221), and the table is the source of truth for
  enforcement. The endpoint needs its own access design: every endpoint this service serves
  verifies a token today, and a test walks the routes to keep it so.
- **Balance snapshots.** The covering index comes first. Snapshots are a separate task if the
  balance read is still slow at real volumes.
- **Unpriced events.** A workspace with uncharged usage shows a higher balance than it should,
  and so can show a better status than it has. `billing-admin recharge` fixes the balance, and
  its settle call announces the result.

## Release

1. Deploy the consumer, or accept that the first messages go to a topic with nobody reading it.
2. Run `billing-admin recharge` to clear any backlog of unpriced events.
3. Check that the default allowance is 100, the agreed figure. The migration seeds it.
4. Run `billing-admin settle` and read who would be announced.
5. Run `billing-admin settle --commit`.

Every workspace has been granted 1,000 credits, and none was below zero on 2026-10-28, so none
would be announced. Step 2 can change that: the test database holds a large backlog of unpriced
events, and charging it lowers balances. A workspace that it takes below zero is announced as
`in_allowance`, and one that it takes below -100 as `overdrawn`. Step 4 shows who it would
announce.

## Risks

| Risk | Mitigation |
|---|---|
| A new ledger writer forgets to settle, and its changes go unannounced | S10 lists every writer. A new writer adds a case to that test (ADR 0003) |
| The balance read on every debit is slow for a workspace with a long ledger | The covering index makes it an index-only scan. Measure on the test database after stage 3 |
| Charging the backlog of unpriced events takes many workspaces below zero at release, and each one is announced as `in_allowance` or `overdrawn` at once | Release steps 2 to 5: recharge, check the figure, dry-run, then commit |
| The ingester is down, so no transition reaches the topic | Transitions wait in the outbox and go out when it restarts. Nothing is lost |
| Lowering the default sends many messages at once | Expected. The consumer handles a burst on the topic |
| A front end already built against the owner-set Budget page has no backend | ADR 0001 records the change. Tell the front-end team when this plan is agreed |

## Open questions

- **Is the consumer live before release step 5?** If not, the go-live messages wait on the topic
  until it subscribes, if the subscription is created first, or are lost.
- **Is the consumer's developer told of the #219 amendment before stage 1 merges?** It adds a
  status and a field, and it drops the guarantees that statuses alternate and that the first
  message is `overdrawn`.
- **Should the front-end team see the plan now,** given that it removes the owner's control of
  the limit from the Budget page?
