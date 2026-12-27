"""PostgreSQL databases holding the schema .NET Marten creates."""

from collections.abc import Iterator
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from testcontainers.community.postgres import PostgresContainer

from pymarten import StoreOptions, StreamIdentity, TenancyStyle

SCHEMA_DIR = Path(__file__).parents[1] / "src/pymarten/schema/sql"


class MartenDatabases:
    """One database for each event store configuration, created when first needed."""

    def __init__(self, server: str) -> None:
        self._server = server
        self._created: set[str] = set()

    def for_options(self, options: StoreOptions, *, metadata: bool = False) -> str:
        """The database that tests with these options share. Optionally one that records event metadata."""
        name = _configuration(options) + ("_metadata" if metadata else "")
        if name not in self._created:
            self._create(name, configuration=name)
            self._created.add(name)
        return self._conninfo(name)

    def empty(self) -> str:
        """A database without any Marten schema. Tests share it, so each must use a schema of its own."""
        if "empty" not in self._created:
            self._create("empty", configuration=None)
            self._created.add("empty")
        return self._conninfo("empty")

    def new(self, options: StoreOptions, *, metadata: bool = False) -> str:
        """An empty database for one test, for when it matters what else is stored."""
        configuration = _configuration(options) + ("_metadata" if metadata else "")
        name = f"{configuration}_{uuid4().hex}"
        self._create(name, configuration=configuration)
        return self._conninfo(name)

    def _conninfo(self, name: str) -> str:
        return f"{self._server}/{name}"

    def _create(self, name: str, *, configuration: str | None) -> None:
        with psycopg.connect(self._conninfo("postgres"), autocommit=True) as connection:
            connection.execute(sql.SQL("create database {}").format(sql.Identifier(name)))
        if configuration is None:
            return
        with psycopg.connect(self._conninfo(name)) as connection:
            connection.execute((SCHEMA_DIR / f"{configuration}.sql").read_bytes())


def _configuration(options: StoreOptions) -> str:
    identity = "guid" if options.stream_identity is StreamIdentity.GUID else "string"
    tenancy = "conjoined" if options.tenancy is TenancyStyle.CONJOINED else "single"
    return f"{identity}_{tenancy}"


def _postgres() -> PostgresContainer:
    # The data is thrown away, so it need not survive a crash. Deadlocks are found sooner than after the usual second.
    settings = "-c fsync=off -c synchronous_commit=off -c full_page_writes=off -c deadlock_timeout=50ms"
    settings += " -c max_prepared_transactions=8"
    return PostgresContainer("postgres:18-alpine", driver=None).with_command(f"postgres {settings}")


@pytest.fixture(scope="session")
def marten_databases() -> Iterator[MartenDatabases]:
    with _postgres() as postgres:
        yield MartenDatabases(postgres.get_connection_url().rpartition("/")[0])
