"""The `Command Timeout` in the connection string of a tenant, as .NET writes it, holds for sessions of that tenant."""

from datetime import timedelta

import psycopg
import pytest

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DatabasePool,
    DatabaseTable,
    DocumentStore,
    ManagedTenantPartitions,
    MultiDatabaseStore,
    SessionOptions,
    StoreOptions,
    TenancyStyle,
)
from pymarten.npgsql import command_timeout_of, to_npgsql
from tests.database import MartenDatabases

TIMEOUTS = "MultiTenancyTests.Bug_5269_command_timeout_from_shard_connection_string"
OPTIONS = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)


async def timeout_of(store: DocumentStore | MultiDatabaseStore, options: SessionOptions | None = None) -> str:
    async with store.query_session(tenant="acme", options=options) as session:
        [value] = await session.query_rows(str, t"select current_setting('statement_timeout')")
        return value


@pytest.mark.baseline(
    f"{TIMEOUTS}.the_shard_connection_string_is_honored",
    f"{TIMEOUTS}.falls_back_to_the_store_default_when_the_shard_says_nothing",
    f"{TIMEOUTS}.an_explicit_store_wide_value_still_wins_over_the_shard",
    f"{TIMEOUTS}.the_session_timeout_still_wins_over_everything",
)
async def test_the_timeout_of_a_tenant(marten_databases: MartenDatabases) -> None:
    master, database = marten_databases.new(None), marten_databases.new(None)
    async with MultiDatabaseStore(table := DatabaseTable(master), OPTIONS) as store:
        await table.add("acme", database)
        assert await timeout_of(store) == "0"

    async def write(text: str) -> None:
        async with await psycopg.AsyncConnection.connect(master) as connection:
            await connection.execute("update mt_tenant_databases set connection_string = %s", (text,))

    await write(f"{to_npgsql(database)};Command Timeout=300")
    async with MultiDatabaseStore(DatabaseTable(master), OPTIONS) as store:
        assert await timeout_of(store) == "5min"
        assert await timeout_of(store, SessionOptions(timeout=timedelta(seconds=7))) == "7s"
    explicit = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, command_timeout=timedelta(seconds=11))
    async with MultiDatabaseStore(DatabaseTable(master), explicit) as store:
        assert await timeout_of(store) == "11s"


async def test_the_timeout_of_a_database_in_a_pool(marten_databases: MartenDatabases) -> None:
    master, database = marten_databases.new(None), marten_databases.new(None)
    options = StoreOptions(
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        tenancy=TenancyStyle.CONJOINED,
        partition_tenants=ManagedTenantPartitions(),
    )
    async with MultiDatabaseStore(pool := DatabasePool(master), options) as store:
        await pool.add_database("one", database)
        async with await psycopg.AsyncConnection.connect(master) as connection:
            await connection.execute(
                "update mt_database_pool set connection_string = connection_string || ';CommandTimeout=42'"
            )
        assert await timeout_of(store) == "42s"


@pytest.mark.baseline(
    f"{TIMEOUTS}.a_database_reports_the_timeout_its_own_connection_string_asks_for",
    f"{TIMEOUTS}.a_database_reports_null_when_its_connection_string_is_silent",
)
def test_reading_the_timeout() -> None:
    assert command_timeout_of("Host=db;Command Timeout=123") == timedelta(seconds=123)
    assert command_timeout_of("Host=db;commandtimeout=30") == timedelta(seconds=30)
    assert command_timeout_of("Host=db;Timeout=3") is None
    assert command_timeout_of("Host=db;Command Timeout=0") is None
    with pytest.raises(ConfigurationError, match="'soon'"):
        command_timeout_of("Host=db;Command Timeout=soon")
