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
        self._templates: set[str] = set()
        self._to_drop: list[str] = []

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

    def new(self, options: StoreOptions | None, *, metadata: bool = False) -> str:
        """An empty database for one test, for when it matters what else is stored. Without options, without tables."""
        configuration = _configuration(options) + ("_metadata" if metadata else "") if options else None
        name = f"{configuration or 'bare'}_{uuid4().hex}"
        self._create(name, configuration=configuration)
        self._to_drop.append(name)
        return self._conninfo(name)

    def drop_new(self) -> None:
        """Drop the databases for one test. All of them together do not fit into the memory of the server."""
        if self._to_drop:
            with psycopg.connect(self._conninfo("postgres"), autocommit=True) as connection:
                while self._to_drop:
                    query = sql.SQL("drop database {} with (force)")
                    connection.execute(query.format(sql.Identifier(self._to_drop.pop())))

    def _conninfo(self, name: str) -> str:
        return f"{self._server}/{name}"

    def _create(self, name: str, *, configuration: str | None) -> None:
        template = "template1" if configuration is None else f"template_{configuration}"
        if configuration is not None and template not in self._templates:
            self._create(template, configuration=None)
            with psycopg.connect(self._conninfo(template)) as connection:
                for part in ("functions", configuration):
                    script = (SCHEMA_DIR / f"{part}.sql").read_text("utf-8")
                    connection.execute(script.replace("pg_temp", "public").encode())
            self._templates.add(template)
        with psycopg.connect(self._conninfo("postgres"), autocommit=True) as connection:
            # Copying is faster than running the script again.
            query = sql.SQL("create database {} template {}")
            connection.execute(query.format(sql.Identifier(name), sql.Identifier(template)))


def _configuration(options: StoreOptions) -> str:
    identity = "guid" if options.stream_identity is StreamIdentity.GUID else "string"
    tenancy = "conjoined" if options.tenancy is TenancyStyle.CONJOINED else "single"
    return f"{identity}_{tenancy}"


def _postgres(image: str = "postgres:18-alpine", extra: str = "") -> PostgresContainer:
    # The data is thrown away, so it need not survive a crash. Deadlocks are found sooner than after the usual second.
    settings = "-c fsync=off -c synchronous_commit=off -c full_page_writes=off -c deadlock_timeout=50ms"
    settings += " -c max_prepared_transactions=8"
    settings += extra
    postgres = PostgresContainer(image, driver=None).with_command(f"postgres {settings}")
    postgres.with_tmpfs_mount("/var/lib/postgresql", "size=4g")
    return postgres


_SERVERS: list[MartenDatabases] = []


@pytest.fixture(autouse=True)
def drop_databases() -> Iterator[None]:
    """Clean up after each test, once its stores are closed."""
    yield
    for databases in _SERVERS:
        databases.drop_new()


def _serve(postgres: PostgresContainer) -> MartenDatabases:
    databases = MartenDatabases(postgres.get_connection_url().rpartition("/")[0])
    _SERVERS.append(databases)
    return databases


@pytest.fixture(scope="session")
def marten_databases() -> Iterator[MartenDatabases]:
    with _postgres() as postgres:
        yield _serve(postgres)


@pytest.fixture(scope="session")
def vector_databases() -> Iterator[MartenDatabases]:
    """On a server that has the extension pgvector."""
    with _postgres("pgvector/pgvector:0.8.7-pg18") as postgres:
        yield _serve(postgres)


@pytest.fixture(scope="session")
def spatial_databases() -> Iterator[MartenDatabases]:
    """On a server that has the extension PostGIS."""
    with _postgres("postgis/postgis:18-3.6-alpine") as postgres:
        yield _serve(postgres)


@pytest.fixture(scope="session")
def time_databases() -> Iterator[MartenDatabases]:
    """On a server that has the extension TimescaleDB."""
    # Its background workers would keep databases from being dropped or copied.
    settings = " -c shared_preload_libraries=timescaledb -c timescaledb.telemetry_level=off"
    with _postgres(
        "timescale/timescaledb:latest-pg18", settings + " -c timescaledb.max_background_workers=0"
    ) as postgres:
        yield _serve(postgres)
