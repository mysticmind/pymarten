"""How a server creates the databases of tenants."""

import asyncio
from collections.abc import AsyncIterator, Awaitable
from datetime import timedelta
from uuid import uuid4

import psycopg
import pytest
from psycopg import AsyncConnection, sql

from pymarten import ConfigurationError, NewDatabase, SingleServer
from tests.database import MartenDatabases

TIMEOUTS = "MultiTenancyTests.provisioning_command_timeout"
CREATING = "StressTests.create_database_Tests"


@pytest.fixture
async def server(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


@pytest.fixture
async def name(server: str) -> AsyncIterator[str]:
    name = f"new_{uuid4().hex[:12]}"
    yield name
    async with await AsyncConnection.connect(server, autocommit=True) as connection:
        await connection.execute(sql.SQL("drop database if exists {} with (force)").format(sql.Identifier(name)))


@pytest.mark.baseline(
    f"{CREATING}.can_create_new_database_when_one_does_not_exist_for_default_tenant_with_DatabaseGenerator",
    f"{CREATING}.can_use_existing_database_without_calling_into_create",
)
async def test_options_of_new_databases(server: str, name: str) -> None:
    owner = f"owner_{uuid4().hex[:12]}"
    async with await AsyncConnection.connect(server, autocommit=True) as connection:
        await connection.execute(sql.SQL("create role {}").format(sql.Identifier(owner)))
        try:
            new = NewDatabase(
                owner=owner,
                template="template0",
                encoding="UTF8",
                lc_collate="C",
                lc_ctype="C",
                tablespace="pg_default",
                connection_limit=7,
            )
            query = (
                "select pg_get_userbyid(datdba)::text, pg_encoding_to_char(encoding)::text, datcollate::text,"
                " datctype::text, datconnlimit from pg_database where datname = %s"
            )
            await SingleServer(server, new_databases=new).provide(name)
            stored = (owner, "UTF8", "C", "C", 7)
            assert await (await connection.execute(query, (name,))).fetchone() == stored
            # One that exists stays as it is.
            await SingleServer(server, new_databases=NewDatabase(connection_limit=1)).provide(name)
            assert await (await connection.execute(query, (name,))).fetchone() == stored
        finally:
            await connection.execute(sql.SQL("drop database if exists {}").format(sql.Identifier(name)))
            await connection.execute(sql.SQL("drop role {}").format(sql.Identifier(owner)))


async def while_blocked(server: str, name: str, creating: Awaitable[object]) -> None:
    """Hold a lock that creating a database has to wait for, until it has waited for a while."""
    async with (
        await AsyncConnection.connect(server) as blocker,
        await AsyncConnection.connect(server, autocommit=True) as watcher,
    ):
        await blocker.execute("lock table pg_database in share mode")
        task = asyncio.ensure_future(creating)
        query = "select 1 from pg_stat_activity where wait_event_type = 'Lock' and query like %s"
        async with asyncio.timeout(60):
            while not task.done() and not (await watcher.execute(query, (f'create database "{name}"%',))).rowcount:
                await watcher.execute("select pg_sleep(0.05)")
        await asyncio.wait([task], timeout=1.5)
        await blocker.rollback()
        await task


@pytest.mark.baseline(
    f"{TIMEOUTS}.a_tenant_database_is_provisioned_under_a_one_second_store_command_timeout",
    f"{TIMEOUTS}.the_same_slow_tenant_database_times_out_with_a_one_second_provisioning_timeout",
    f"{TIMEOUTS}.the_single_server_tenancy_defaults_to_two_minutes",
    f"{TIMEOUTS}.the_single_server_tenancy_takes_its_configured_provisioning_timeout",
)
async def test_creating_has_its_own_timeout(server: str, name: str) -> None:
    assert NewDatabase().timeout == timedelta(minutes=2)
    impatient = SingleServer(server, new_databases=NewDatabase(timeout=timedelta(seconds=1)))
    with pytest.raises(psycopg.errors.QueryCanceled):
        await while_blocked(server, name, impatient.provide(name))
    assert not await impatient.has_database(name)
    strict = psycopg.conninfo.make_conninfo(server, options="-c statement_timeout=1000")
    patient = SingleServer(strict)
    await while_blocked(server, name, patient.provide(name))
    assert await patient.has_database(name)


def test_a_timeout_is_positive() -> None:
    with pytest.raises(ConfigurationError, match="millisecond"):
        NewDatabase(timeout=timedelta())
