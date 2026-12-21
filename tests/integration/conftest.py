"""Fixtures for the tests that need a real database.

These live here rather than in tests/conftest.py so nothing under tests/ outside this
directory can request `db_session` or `client`. The fast suite therefore has no way to start
a container, enforced by where the fixture is defined rather than by a runtime check.

tests/conftest.py keeps the token claim sets, which both halves need.
"""

import os
import subprocess
import sys
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest
from eodhp_utils.pulsar import messages
from faker import Faker
from fastapi.testclient import TestClient

# noinspection PyPackageRequirements
from pulsar import Message
from sqlalchemy import Connection, Engine, create_engine, event, text
from sqlalchemy.orm import Session, sessionmaker
from testcontainers.community.postgres import PostgresContainer

from accounting_service import db, settings
from accounting_service.app.app import app as fastapi_app
from accounting_service.app.authz import decode_jwt_token
from accounting_service.ingester.messager import (
    AccountingIngesterMessager,
    WorkspaceSettingsIngesterMessager,
)
from tests.conftest import TOKEN_HUB_ADMIN

REPO_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="session")
def postgres_container() -> Iterator[PostgresContainer]:
    """A throwaway PostgreSQL for the whole test session.

    A real PostgreSQL because the schema cannot be expressed in SQLite: date_trunc expression
    indexes have no equivalent.

    The version matches the oldest deployed database rather than the newest available, so a
    feature the deployed estate does not have fails here rather than in a migration job. See
    the note in dev/check_migrations.py. Override with PG_IMAGE.

    A container rather than a shared instance because the suite creates the schema, so the
    tests cannot destroy a real database - they never learn how to reach one.
    """
    with PostgresContainer(os.environ.get("PG_IMAGE", "postgres:14"), driver="psycopg") as container:
        os.environ["SQL_DRIVER"] = "postgresql+psycopg"
        os.environ["SQL_HOST"] = container.get_container_host_ip()
        os.environ["SQL_PORT"] = str(container.get_exposed_port(5432))
        os.environ["SQL_USER"] = container.username
        os.environ["SQL_PASSWORD"] = container.password
        os.environ["SQL_DATABASE"] = container.dbname
        os.environ["SQL_SCHEMA"] = "public"

        # Nothing has read the settings or built the engine yet, because both are cached
        # functions rather than module-level values. This is where the container's address
        # takes effect.
        settings.get_settings.cache_clear()
        db.get_engine.cache_clear()
        db.get_sessionmaker.cache_clear()

        yield container


@pytest.fixture(scope="session")
def db_schema(postgres_container: PostgresContainer) -> None:
    """Migrate the empty container to head once, so the tests run on the schema and seed data a
    deployment has.

    Migrated rather than built by `create_all`, because the migrations write data the code
    depends on: the default allowance (T16) exists only as a row the migration seeds.

    In a subprocess, as in dev/check_migrations.py. alembic/env.py reads the database address
    from the environment, which `postgres_container` has already set.
    """
    result = subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"alembic upgrade head failed:\n{result.stdout}\n{result.stderr}"


@contextmanager
def migrated_database(postgres_container: PostgresContainer, name: str) -> Iterator[Engine]:
    """An engine on a database of its own in the session's container, migrated to head.

    For tests whose transactions must really commit, which the rolled-back `db_connection`
    cannot hold. The database is dropped on exit, so whatever was committed goes with it.
    """
    host = postgres_container.get_container_host_ip()
    port = str(postgres_container.get_exposed_port(5432))
    user = postgres_container.username
    password = postgres_container.password
    address = f"postgresql+psycopg://{user}:{password}@{host}:{port}"

    admin = create_engine(f"{address}/{postgres_container.dbname}", isolation_level="AUTOCOMMIT")
    with admin.connect() as connection:
        connection.execute(text(f"DROP DATABASE IF EXISTS {name} WITH (FORCE)"))
        connection.execute(text(f"CREATE DATABASE {name}"))

    env = dict(os.environ) | {"SQL_DATABASE": name, "SQL_HOST": host, "SQL_PORT": port}
    result = subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"alembic upgrade head failed:\n{result.stdout}\n{result.stderr}"

    engine = create_engine(f"{address}/{name}")
    try:
        yield engine
    finally:
        engine.dispose()
        with admin.connect() as connection:
            connection.execute(text(f"DROP DATABASE IF EXISTS {name} WITH (FORCE)"))
        admin.dispose()


@pytest.fixture
def db_connection(db_schema: None) -> Iterator[Connection]:
    """A connection with an open transaction that is rolled back when the test ends.

    SQLAlchemy's documented recipe for test suites. Everything a test does - through the
    fixture session, the API, or the ingester - happens inside this one transaction, so
    rolling it back returns the database to an empty schema and no test has to clean up.
    """
    connection = db.get_engine().connect()
    transaction = connection.begin()

    try:
        yield connection
    finally:
        transaction.rollback()
        connection.close()


@pytest.fixture
def db_session_factory(db_connection: Connection) -> sessionmaker[Session]:
    """A session factory whose sessions join the test's transaction.

    Pass this to DBIngester. Without it the ingester opens sessions on the process-wide
    engine, outside the test's transaction, and its commits survive the test.
    """
    return sessionmaker(bind=db_connection, join_transaction_mode="create_savepoint")


@pytest.fixture
def db_session(db_session_factory: sessionmaker[Session]) -> Iterator[Session]:
    """A session joined to the test's transaction.

    join_transaction_mode="create_savepoint" turns the session's own commits into savepoint
    releases, so code under test can call commit() freely and the outer rollback still
    discards everything.
    """
    with db_session_factory() as session:
        yield session


def fake_event_known_times() -> tuple[messages.BillingEvent, datetime, datetime]:
    faker = Faker()

    ############# Setup
    bemsg: messages.BillingEvent = messages.BillingEvent.get_fake()

    start = faker.past_datetime("-30d", tzinfo=UTC)
    end = start + faker.time_delta("+10m")
    bemsg.event_start = start.isoformat()
    bemsg.event_end = end.isoformat()

    return bemsg, start, end


def msg_to_pulsar_msg(klass: type, inmsg: object) -> Message:
    # noinspection unresolved-references
    schema = klass.get_schema()

    testmsg = Mock()
    testmsg.data = Mock(return_value=schema.encode(inmsg))
    # noinspection protected-member
    msg = Message._wrap(testmsg)
    msg._schema = schema

    return msg


def bemsg_to_pulsar_msg(bemsg: messages.BillingEvent) -> Message:
    return msg_to_pulsar_msg(AccountingIngesterMessager, bemsg)


def wsmsg_to_pulsar_msg(bemsg: messages.WorkspaceSettings) -> Message:
    return msg_to_pulsar_msg(WorkspaceSettingsIngesterMessager, bemsg)


@pytest.fixture
def client(db_session: Session) -> Iterator[TestClient]:
    """A FastAPI test HTTP client, authenticated as a hub_admin.

    hub_admin by default because it short-circuits every tier check. Use the
    `authenticate_as` fixture to swap in a different token.

    The overrides are cleared on teardown: they live on the shared application object, so a
    token left installed would leak into whichever test ran next.
    """

    def override_get_db() -> Iterator[Session]:
        try:
            yield db_session
        finally:
            pass

    fastapi_app.dependency_overrides[db.get_session] = override_get_db
    fastapi_app.dependency_overrides[decode_jwt_token] = lambda: TOKEN_HUB_ADMIN

    yield TestClient(fastapi_app)

    fastapi_app.dependency_overrides.clear()


@pytest.fixture
def counting_selects() -> Callable[[], AbstractContextManager[list[str]]]:
    """Record the SELECT statements issued inside a block.

    For asserting what a read path costs. A query per row is invisible to every other kind of
    test: the response is correct and the suite is green.

        with counting_selects() as statements:
            client.get(...)
        assert len(statements) == 2
    """

    @contextmanager
    def _counting() -> Iterator[list[str]]:
        recorded: list[str] = []

        def before(
            _conn: object,
            _cursor: object,
            statement: str,
            _params: object,
            _context: object,
            _executemany: object,
        ) -> None:
            if statement.lstrip().upper().startswith("SELECT"):
                recorded.append(statement)

        engine = db.get_engine()
        event.listen(engine, "before_cursor_execute", before)
        try:
            yield recorded
        finally:
            event.remove(engine, "before_cursor_execute", before)

    return _counting


@pytest.fixture
def authenticate_as(client: TestClient) -> Callable[[dict[str, Any]], None]:
    """Replace the claims the API sees for the rest of the test.

    Overrides are consulted per request, so this can be called after the client
    exists and as many times as a test needs.

    This bypasses `decode_jwt_token` itself. A test covering a missing or
    malformed Authorization header must leave the override alone and let the real
    function run.
    """

    def _authenticate_as(claims: dict[str, Any]) -> None:
        fastapi_app.dependency_overrides[decode_jwt_token] = lambda: claims

    return _authenticate_as
