# UK EO Data Hub Platform: accounting service

This is the EODH accounting service, which

- receives accounting information from around the system via Pulsar,
- maintains a record of this information in a PostgreSQL database,
- serves accounting information to authorized users,
- loads and serves pricing information.

# Development of this component

## Getting started

Install [uv](https://docs.astral.sh/uv/getting-started/installation/) and run:

```commandline
make setup
```

## Building and testing

A number of `make` targets are defined:

- `make test`: run tests continuously
- `make testonce`: run tests once
- `make format`: lint and reformat
- `make check`: run type checking and linting in check mode
- `make dockerbuild`: build a `latest` Docker image (use `make dockerbuild VERSION=1.2.3` for a release image)
- `make dockerpush`: push a `latest` Docker image (again, you can add `VERSION=1.2.3`)


## Managing dependencies

Dependencies are specified in `pyproject.toml`. After changing them, run `uv sync` to update the lockfile and
virtual environment.

## Running the server locally

Different `.env` files are supported. Set the environment variable `APP_ENV` to use a named `.i<env name>.env` file, or unset it to use the plain `.env` file.

For instance, to use `.testing.env` execute:

```commandline
APP_ENV=testing uv run ...
```

### Tokens

Every endpoint needs a bearer token. The deployed API verifies it against the Keycloak realm at `KEYCLOAK_BASE_URL`, and it does not start when that setting is unset.

`make run` and `docker compose up` run `dev/local_api.py` instead. It takes the claims from the token without checking them, so you can call the API as anyone. Mint a token with `dev/local_token.py`:

```commandline
export TOKEN=$(uv run python -m dev.local_token --hub-admin)
uv run python -m dev.local_token --member workspace1 --owner workspace2
```

`--hub-admin` passes every check. Use `--member`, `--admin` and `--owner` (each repeatable) and `--billing-account` to test the narrower tiers. These tokens are unsigned, so the real API refuses them.

A missing or invalid token, or one that names no user where a write needs one, is a 401. A valid token that is not allowed what it asks for is a 403: for example, a token with no access to the workspace it reads, or one that is not a hub admin's on a hub-admin-only write.

To verify tokens locally, set `KEYCLOAK_BASE_URL` to a deployed platform (for example `https://test.eodatahub.org.uk`), run `make run-verified`, and use a real token from that platform.

## Database migrations

This service manages its schema with [Alembic](https://alembic.sqlalchemy.org/). Migrations live in `alembic/versions/`.

`docker compose up` applies migrations for you: a `migrate` service runs `alembic upgrade head` before `api` and `ingester` start. A deployed environment applies migrations the same way, through a Kubernetes Job that runs before the new version starts.

To change the schema, edit the models in `accounting_service/models.py`, then generate a migration against your local database:

```commandline
SQL_DRIVER=postgresql+psycopg SQL_HOST=localhost SQL_PORT=5433 uv run alembic revision --autogenerate -m "describe the change"
```

Set `SQL_DRIVER` to `postgresql+psycopg`, even if you normally use SQLite. Some indexes are PostgreSQL-only, and autogenerate silently leaves them out under any other driver. Review the generated file before committing it - autogenerate does not always get everything right.

# Management of this Component

## Adding BillingItems (SKUs) and credit rates

### Add or update a billing item

The ingester creates a BillingItem automatically when it receives a Pulsar message for a SKU it does not know. The new item has no `name` or `unit`, so it does not display correctly in UIs. This logs an exception, but it is not a service failure.

To set the `name` and `unit` for the permanent catalog of known items, add the SKU to `accounting.conf`:

- Locally: edit `dev/accounting.conf`.
- In a deployed environment: edit the `products-prices` ConfigMap for that environment in `eodhp-argocd-deployment`.

```yaml
items:
  - sku: my-sku
    name: My product
    unit: "GB-s"
```

The ingester loads this file on startup and updates any item with a matching SKU, including one it created automatically. Redeploy the ingester to apply a change.

For a one-off fix that should not wait for a redeploy - eg. correcting a stub item right after it appears - use `billing-admin` instead:

```commandline
uv run billing-admin update-item --sku my-sku --name "My product" --unit "GB-s"
```

`billing-admin add-item` creates an item with no rate. Both commands connect directly to the database, so point them at the right one first, eg. through a `kubectl port-forward`, the same way you would for `alembic`.

### Change a credit rate

Rates are not set one at a time. A pricing policy covers every rate and every category multiplier together, and loading `accounting.conf` either matches the policy already in force or mints a new version of it. There is no `set-price` command, because a single price row has no meaning against a policy.

To change a rate, edit the `pricing_policy` section of the configuration document and restart the ingester:

```yaml
pricing_policy:
  valid_from: "2025-01-01T00:00:00Z"
  default_category: standard
  reason: "Why this calibration happened"
  rates:
    - sku: my-sku
      credits_per_unit: 0.001
  category_multipliers:
    - category: standard
      multiplier: 1
```

Restarting with the file unchanged writes nothing. A new version is minted only when a rate, a multiplier, the default category or `valid_from` changes. Rewording `reason` is not a calibration and mints nothing.

Nothing converts credits to money. A user who needs credits asks a hub admin, who grants them.

Run `uv run billing-admin ls` to see every item with its rate under the policy in force, or `uv run billing-admin ls my-sku` for that SKU's rate in every policy.

Over HTTP:

```commandline
GET /accounting/prices
GET /accounting/pricing-policy
```

`prices` is one row per SKU. `pricing-policy` is the whole rate card as one version - every rate, every category multiplier and the default category. Version history is not served; `billing-admin ls my-sku` is the way to read it.

Both need a token, as every endpoint here does apart from `/accounting/health`. Neither looks at its claims: the rates in force are the same for every caller, but they are not public.

## Credits and the ledger

Every billing event the ingester records is priced and written to the credit ledger as one debit. The ledger is append-only: nothing updates or deletes a row, and a correction is a new row referencing the one it corrects. Debits are negative and grants positive, so a balance is the sum of the ledger.

Each debit stores the quantity metered, the pricing policy version that priced it, and the workspace category resolved at the time. That is what lets a charge be explained months later, after the rates have changed and after the workspace has moved to a different category.

### Read a workspace's credits

```commandline
uv run billing-admin ledger my-workspace
```

This shows the recent transactions and the balance. Over HTTP:

```commandline
GET /workspaces/my-workspace/accounting/balance
GET /workspaces/my-workspace/accounting/ledger
GET /workspaces/my-workspace/accounting/ledger?type=grant
GET /workspaces/my-workspace/accounting/ledger/{transaction}
```

`balance` is the total. `ledger` lists the movements behind it, newest first, paged with `limit` and `after` and filtered to one kind with `type=grant`, `type=debit` or `type=reversal`. The last returns one transaction and, for a charge, the arithmetic behind it. All need a token holding membership of the workspace.

The ledger lists every movement as recorded, including reversals. The usage endpoints below net a reversal against the charge it corrects and show neither.

`GET /workspaces/my-workspace/accounting/usage-data` is paged with `limit` and `after`. An aggregated read's `after` taken from a different range is a 404, as an unknown `after` already is.

A hub admin can read every workspace at once:

```commandline
GET /accounting/workspaces
```

One row per workspace, sorted by name: its balance, billing account, pricing category, and the credits granted to it less any grant reversed. `category` is the category the workspace is charged under. A workspace with no category assigned, or with one the policy in force has no multiplier for, reports the policy's default category. `assigned_category` gives the assignment as stored, so a mistyped one is visible. The list is whole and takes no parameters; filtering by balance is left to the caller.

### List workspaces

```commandline
uv run billing-admin workspaces
uv run billing-admin workspaces --unmapped
uv run billing-admin workspaces --ungranted
```

The first lists every workspace that has sent usage, has an account mapping, has been granted credits or has been assigned a category, one name per line and nothing else, so it can drive a loop:

```commandline
for workspace in $(uv run billing-admin workspaces); do
    uv run billing-admin ledger "$workspace"
done
```

The second lists only workspaces with usage but no account mapping. Their usage is recorded and priced but cannot be tied to an account. Errors go to stderr, so a failure cannot be read as a list of workspace names.

The third leaves out every workspace that has ever had a grant, including a grant that was later reversed. The service has no creation date for a workspace, so this is how to find new workspaces that have no credits. Check the list, then grant to each one:

```commandline
for workspace in $(uv run billing-admin workspaces --ungranted); do
    uv run billing-admin grant --workspace "$workspace" --amount 1000 --reason "Welcome"
done
```

A workspace drops off the list once it has a grant. If the loop fails partway, run it again and it grants only to the workspaces it missed. `--ungranted` and `--unmapped` can be used together.

### Grant credits

```commandline
uv run billing-admin grant --workspace my-workspace --amount 1000 --reason "Pilot allocation"
```

The reason is recorded on the transaction. Add `--by UUID` to record which hub admin made the grant. Without `--id`, a grant is not idempotent, so running the command twice grants twice. To make a re-run safe, choose the grant's id yourself:

```commandline
uv run billing-admin grant --workspace my-workspace --amount 1000 --reason "Pilot allocation" --id 456e15d1-d01b-4060-8b7b-85b93ecbf050
```

Run again with the same id, workspace, amount and reason, it exits 0, says the grant was already made, and grants nothing more. An id already used for a different grant or another transaction is refused.

### Set a workspace's pricing category

```commandline
uv run billing-admin set-category --workspace my-workspace --category commercial
```

The category selects which multiplier applies to every rate. The workspace service is the authority on it and will send it over Pulsar; until then nothing populates the table and every workspace prices under the policy's `default_category`.

A category with no multiplier in the policy is not an error. Usage prices under the default instead, and the command warns when it cannot find a multiplier for what you set.

Recategorising changes what happens next. Charges already written keep the category they were priced under.

### Set a workspace's allowance

The allowance is how far below zero a workspace's balance may go before the workspace is overdrawn. Every workspace has the default, 100 credits, unless a hub admin sets an override for it:

```commandline
uv run billing-admin set-allowance my-workspace 500 --reason "Grant pending"
uv run billing-admin set-allowance my-workspace unlimited --reason "Platform team"
uv run billing-admin clear-allowance my-workspace --reason "Grant arrived"
uv run billing-admin set-allowance --default 150 --reason "Agreed at review"
```

Add `--by UUID` to record which hub admin made the change. `uv run billing-admin allowance my-workspace` shows the allowance in force and every change to it. The API has the same writes for a `hub_admin`: `PUT` and `DELETE /workspaces/{workspace}/accounting/allowance`, and `PUT /accounting/allowance/default`.

The API grants credits too: `PUT /workspaces/{workspace}/accounting/grants/{grant_id}` with `{"credits": "1000", "reason": "Pilot allocation"}`. It makes the same grant as `billing-admin grant`, records the token's `sub` as who made it, and returns the grant with the workspace's new balance. The client chooses `grant_id`, a UUID, so a retry is safe: a new grant is a 201, and the same request again is a 200 with the same grant and nothing more granted. Reusing the id for a different workspace, amount or reason, or for a transaction that is not a grant, is a 409. `credits` must be a decimal string greater than zero and `reason` must not be blank, or it is a 422. There is no upper limit on one grant. A token that is not a hub admin's is a 403, as for every other refusal, and a missing or invalid token is a 401. A repeat returns the workspace's balance now, not its balance just after the original grant.

### Follow a workspace's credit status

A workspace is `in_credit` at a balance of 0 or more, `in_allowance` below 0 but within its allowance, and `overdrawn` past it. Every write to a balance or an allowance works the status out again, and records a transition when it changes. `uv run billing-admin credit-status my-workspace` lists them.

The ingester publishes each transition to Pulsar as a `WorkspaceCreditStatusTransition` (from `eodhp-utils`), keyed by workspace. The API and `billing-admin` do not publish: their transitions wait for the ingester. If the ingester stops, transitions wait in the database and go out when it starts again.

| Setting | Default | What it does |
|---|---|---|
| `PULSAR_TOPIC_CREDIT_STATUS_TRANSITIONS` | `workspace-credit-status-transitions` | The topic the ingester publishes transitions to. The ingester needs permission to produce to it |
| `TRANSITION_RELAY_INTERVAL` | `5` | Seconds between the ingester's checks for transitions to publish |

To send a workspace's latest transition again, for example to a consumer that missed it, run `uv run billing-admin resend-status my-workspace`, or `--all` for every workspace. The message keeps its original `uuid`.

### Record credit status at go-live

Balances written before credit status existed have no status recorded. After a deployment that adds it, run these in the environment's ingester pod, where the code matches the migrated schema:

1. Run `uv run --no-sync billing-admin recharge` to see the unpriced events. It writes nothing.
2. Run `uv run --no-sync billing-admin recharge --commit` to charge them. Each batch records the transitions its debits bring before it commits, so this records most of the go-live transitions. On a large backlog it runs for hours: start it with `nohup` and follow the progress lines it prints to stderr after each batch.
3. Run `uv run --no-sync billing-admin settle` to see what is left. It finds workspaces that went below 0 from charges made before the deployment, which the recharge did not touch. It often finds nothing.
4. If step 3 lists any transitions, run `uv run --no-sync billing-admin settle --commit` to record them.
5. Check that the ingester published them. Every row should have `published_at` set:

   ```sql
   SELECT status, previous_status, count(*) AS rows,
          count(*) FILTER (WHERE published_at IS NULL) AS unsent
   FROM credit_status_transition
   GROUP BY 1, 2 ORDER BY 1, 2;
   ```

   The ingester also logs `Sent N credit status transitions`, but only when it runs with `-vv` or higher.

### Walk through the whole path locally

This exercises configuration, pricing, the ledger and the read endpoints. Start the whole stack, which includes Pulsar, the ingester and the API:

```commandline
docker compose --profile messaging up
```

`billing-admin` and `inject` run on the host, so point them at the local database first. Check where they are pointing before you write anything:

```commandline
export SQL_HOST=localhost SQL_PORT=5433 SQL_USER=accounting SQL_PASSWORD=changeme
export SQL_DATABASE=accounting SQL_SCHEMA=public
```

Environment variables take priority over `.env`, so this overrides whatever that file holds. `grant` and `set-category` write to whichever database they reach, and neither asks for confirmation.

1. Grant the workspace some credits.

   ```commandline
   uv run billing-admin grant --workspace my-workspace --amount 1000 --reason "Demo"
   ```

2. Send an hour of CPU time.

   ```commandline
   uv run inject billing-event --workspace my-workspace --sku cpu-seconds --quantity 3600
   ```

3. Read the ledger. One debit, and a balance below 1000.

   ```commandline
   uv run billing-admin ledger my-workspace
   ```

4. Ask why the charge was what it was. Take the transaction ID from the table above. The endpoint needs a token. A hub admin passes every tier check (see [Tokens](#tokens)).

   ```commandline
   export TOKEN=$(uv run python -m dev.local_token --hub-admin)
   curl -H "Authorization: Bearer $TOKEN" \
     localhost:8000/workspaces/my-workspace/accounting/ledger/$TRANSACTION
   ```

   The `pricing` object gives the quantity, the credits per unit, the category, the multiplier and the policy version.

   The balance endpoint takes the same token:

   ```commandline
   curl -H "Authorization: Bearer $TOKEN" localhost:8000/workspaces/my-workspace/accounting/balance
   ```

5. Read the ledger over HTTP, and then the grants alone.

   ```commandline
   curl -H "Authorization: Bearer $TOKEN" localhost:8000/workspaces/my-workspace/accounting/ledger
   curl -H "Authorization: Bearer $TOKEN" "localhost:8000/workspaces/my-workspace/accounting/ledger?type=grant"
   ```

   The first lists every movement, newest first: the debit from step 2 and the grant from step 1. The second is the grant on its own, with the reason it was given.

6. Read the usage, which reports both what was metered and what it cost.

   ```commandline
   curl -H "Authorization: Bearer $TOKEN" \
     "localhost:8000/workspaces/my-workspace/accounting/usage-data?time-aggregation=day"
   ```

   Each row carries `quantity` in the SKU's own units and `credits` for the same consumption. Drop `time-aggregation` for one row per event rather than daily totals.

7. Make the category matter. Set the workspace to `academic`, which the local configuration halves, and send the same usage again.

   ```commandline
   uv run billing-admin set-category --workspace my-workspace --category academic
   uv run inject billing-event --workspace my-workspace --sku cpu-seconds --quantity 3600
   uv run billing-admin ledger my-workspace
   ```

   The second charge is half the first.

8. Recalibrate. Change `cpu-seconds` to `0.002` in `dev/accounting.conf` and restart the ingester, which loads the file and mints a new policy version.

   ```commandline
   docker compose restart ingester
   uv run inject billing-event --workspace my-workspace --sku cpu-seconds --quantity 3600
   uv run billing-admin ledger my-workspace
   ```

   The third charge uses the new rate. Run step 4 against the first transaction again: it still reports the rate and the policy version that priced it.

The last step is the point of versioning a policy. The past does not move when the rates do.

## Incompatible Schema

If you get an incompatible schema error and are sure it's safe to upgrade then you can delete the schema in a cluster.

- Install pulsar admin tools:
  - wget https://archive.apache.org/dist/pulsar/pulsar-4.0.1/apache-pulsar-4.0.1-bin.tar.gz
  - tar xf apache-pulsar-4.0.1-bin.tar.gz
  - sudo apt install openjdk-17-jre
- Forward Pulsar ports:
  - kubectl port-forward service/pulsar-proxy -n pulsar 8080:8080 # Admin port
  - kubectl port-forward service/pulsar-proxy -n pulsar 6650:6650
- Delete schema:
  - ./apache-pulsar-4.0.1/bin/pulsar-admin schemas delete persistent://public/default/billing-events

## Adding a Test Entry

Send a fake billing event onto Pulsar, to exercise the ingester without a real event source:

- Forward Pulsar ports: `kubectl port-forward service/pulsar-proxy -n pulsar 6650:6650` (skip this if you are running `docker compose --profile messaging up` locally).
- `uv run inject billing-event --workspace my-workspace` (add `--sku` and `--quantity` to change what it sends; both default to a CPU-time reading).

To associate a workspace with an account, which the ingester needs before it will attribute usage: `uv run inject workspace-settings --workspace my-workspace`.

`inject` does not yet send consumption rate samples, so the one-hour windowing in `ConsumptionSampleRateIngesterMessager` has to be exercised through the tests. Run `uv run inject --help` for what is available.
