# accounting-service

Platform accounting for EODH: usage arrives over Pulsar, prices and usage go out over HTTP.
`README.md` covers what it does and how to start it. This file records what is easy to get
wrong.

## Commands

| Command | What it is for |
|---|---|
| `make test-unit` | 243 tests, no database, about a second. Run this on every change |
| `make test-integration` | The rest. Needs Docker; starts a throwaway PostgreSQL |
| `make testonce` | Everything |
| `make check` | The gate: ruff, format, pyright, validate-pyproject, check-migrations |
| `make check-migrations` | Applies every revision to an empty container, then `alembic check` |
| `make run` | The API, with reload and without token verification (`dev/local_api.py`) |
| `make run-verified` | The real API. Needs `KEYCLOAK_BASE_URL` |
| `make run-ingester` | Needs Pulsar on localhost:6650 |

Run `make check` before reporting a change as done.

## Layout

- `models.py` — every table, deliberately all in one module. `alembic/env.py` imports
  `metadata` from here, and a table declared elsewhere would need its own import in
  `env.py` to reach the metadata.
- `allowance.py`, `configuration.py`, `pricing.py`, `consumption.py` — the rules, as pure
  functions over frozen Pydantic models with no session. New logic belongs here rather than
  on a table class.
- `timestamps.py` — `as_utc`, `datetime_default_to_utc`.
- `db.py`, `settings.py` — engine and settings, cached and resolved on first use rather
  than at import.
- `app/` — routes, response models, authorisation, dependencies.
- `ingester/` — Pulsar messagers.
- `dev/` — `billing_admin.py` (admin CLI), `inject.py` (send test messages),
  `check_migrations.py`, `local_api.py` and `local_token.py` (see Tokens below), and
  `accounting.conf` for local runs.

## Tests

`tests/` needs no database and must stay that way. The fixtures that start a container live
in `tests/integration/conftest.py`, so nothing outside that directory can reach one. Put a
new test in `tests/` unless it asserts something only PostgreSQL can answer, such as
whether a constraint refuses a write.

The integration database is migrated by alembic, not built by `create_all`, because the
migrations seed data the code needs: the default allowance exists only as a seeded row. A new
table therefore reaches the tests only through a revision.

A test that drives the ingester must pass `session_factory=db_session_factory`, or its
writes land outside the test's transaction and survive the rollback.

## Schema and migrations

PostgreSQL only. No driver branching and no SQLite.

- Tables are SQLModel classes and there is no `Base`. `table=True` turns Pydantic
  validation off, so never spread an unvalidated dict into a table class.
- Declare timestamps with the `aware_timestamp()` factory. A bare `datetime` annotation
  becomes TIMESTAMP WITHOUT TIME ZONE, which discards the offset on write. This has been
  fixed three times; `tests/test_schema.py` now guards it.
- Constraint names come from the naming convention on `SQLModel.metadata`. Check
  constraints are the exception and must be named in the model, bare name only.
- Write a revision by autogenerating against a container already migrated to head, then
  reading what it produced. `dev/check_migrations.py` shows the container setup.
- Deployed databases are migrated, never recreated. Some were stamped rather than migrated,
  so `alembic check` against a deployed database can disagree with a local one.

## Type checking

Configured in `pyproject.toml` under `[tool.pyright]`. There was a `pyrightconfig.json`
alongside it, which pyright loads in preference and which made that whole section inert; it
has been folded in and removed.

`accounting_service` and `alembic` are held to `standard`, where a bad attribute or argument
is an error, and both are clean under it. `reportArgumentType` and
`reportAttributeAccessIssue` are off for `tests` and `dev` through `executionEnvironments`,
because eodhp_utils declares its Pulsar message classes with field descriptors that no type
checker can read as their value types. Keep the package and the migrations clean rather than
widening that exemption to cover them.

Reach for `col()` from sqlmodel before reaching for a suppression. SQLModel declares fields as
plain annotations, so `Thing.name == x` is a `bool` and `select(Thing.count)` is
`select(int)` as far as a checker is concerned; `col(Thing.name) == x` hands back the column
and types correctly. It works in `where`, `join`, `order_by` and `select`, and it is a fix
rather than a silencing - `models.py`'s file-level suppression exists because its queries
predate this habit.

`models.py` used to carry a file-level suppression of five rules; it does not any more, and
should not again. Its module docstring records the three things `col()` cannot fix -
`__tablename__`, `selectinload`, and building a row through a relationship - each suppressed
on the line it occurs. Keep suppressions inline and rule-specific: one line with a reason
beats a header covering a file.

## Tokens

The API verifies every token itself: RS256 against the realm's JWKS, the audience, `iss`,
and a required `exp`, with 10 seconds of leeway. The lifespan builds the verifier
(`authz.verifier()`), so the API refuses to start without `KEYCLOAK_BASE_URL`, whatever is
in `dependency_overrides`. Keycloak being unreachable is a 503, not a 401.

The only bypass is `dev/local_api.py`, which replaces the lifespan and overrides
`decode_jwt_token` with `local_claims`, an unverified decode. Compose and `make run` use it,
and `.dockerignore` keeps it out of the image. Keep the bypass an entrypoint. Do not make it
a setting: a deployment can set any environment variable, but switching to this module means
changing the container's command (T24). Importing it changes the shared app, so tests
import `local_claims` from `dev/local_token.py` instead.

## Docker

Pass `--build` after any dependency change: `docker compose up --build`. The compose file
mounts the source but not `.venv`, so a stale image runs current code against old
dependencies and dies on import.

`docker compose up` does not propagate a service's exit code, so a failed migration looks
like a successful run. Use `docker compose run --rm migrate` for one-shot tasks.

## Design docs

The design lives outside this repo, in the platform guide at
`~/Projects/eodh/eodhp-guide/docs/explanation/design-decisions/`. It used to live in its own
repository under `~/Documents/Sparkgeo/Projects/eodh/Accounting and billing/`, which has
been deleted.

- `credits-ledger-scoping.md` — the task list, T1 to T21, with a Status column
- `credits-ledger-schema.md` — table specifications and the schema conventions
- `credits-ledger-design-decisions.md` — D1 to D12, each decision and why
- `accounting-billing-backend-adr.md` — ADR-001, the case for the credit model

The same directory holds the wider accounting and billing design — the UX pages and the
proposed endpoint table — and `index.md` lists the lot. It is a mkdocs site: filenames are
kebab-case, links between pages are relative (`credits-ledger-schema.md`), every page carries
frontmatter with a `title` and a `doc_status`, and a new page needs a line in `index.md`. The
guide's own `README.md` defines the frontmatter fields and the tag taxonomy.

Code comments cite decisions as D-numbers and tasks as T-numbers. When a task is finished,
mark it in the scoping doc's Status column.
