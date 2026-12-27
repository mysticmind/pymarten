"""PostgreSQL databases holding the schema .NET Marten creates."""

from collections.abc import Iterator
from pathlib import Path

import psycopg
import pytest
from psycopg import sql
from testcontainers.community.postgres import PostgresContainer

from pymarten import StoreOptions, StreamIdentity, TenancyStyle

SCHEMA_DIR = Path(__file__).parent / "compat" / "schema"


class MartenDatabases:
    """One database for each event store configuration, created when first needed."""

    def __init__(self, server: str) -> None:
        self._server = server
        self._created: set[str] = set()

    def for_options(self, options: StoreOptions) -> str:
        identity = "guid" if options.stream_identity is StreamIdentity.GUID else "string"
        tenancy = "conjoined" if options.tenancy is TenancyStyle.CONJOINED else "single"
        name = f"{identity}_{tenancy}"
        conninfo = f"{self._server}/{name}"
        if name not in self._created:
            with psycopg.connect(f"{self._server}/postgres", autocommit=True) as connection:
                connection.execute(sql.SQL("create database {}").format(sql.Identifier(name)))
            with psycopg.connect(conninfo) as connection:
                connection.execute((SCHEMA_DIR / f"{name}.sql").read_bytes())
            self._created.add(name)
        return conninfo


@pytest.fixture(scope="session")
def marten_databases() -> Iterator[MartenDatabases]:
    with PostgresContainer("postgres:18-alpine", driver=None) as postgres:
        yield MartenDatabases(postgres.get_connection_url().rpartition("/")[0])
