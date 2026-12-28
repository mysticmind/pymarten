"""Connections of the library are closed, whatever happens."""

import asyncio

import psycopg
import pytest

from pymarten.liveness import OwnConnection
from tests.database import MartenDatabases


async def test_a_cancelled_commit_closes_the_connection(marten_databases: MartenDatabases) -> None:
    conninfo = marten_databases.new(None)
    with psycopg.connect(conninfo) as setup:
        setup.execute("create table slow (id int)")
        setup.execute(
            "create function wait_long() returns trigger language plpgsql as"
            " $$ begin perform pg_sleep(30); return null; end $$"
        )
        setup.execute(
            "create constraint trigger later after insert on slow initially deferred"
            " for each row execute function wait_long()"
        )
    opened: list[OwnConnection] = []

    async def write() -> None:
        async with await OwnConnection.connect(conninfo) as connection:
            await connection.execute("insert into slow values (1)")
            opened.append(connection)

    task = asyncio.create_task(write())
    while not opened:  # noqa: ASYNC110
        await asyncio.sleep(0.01)
    await asyncio.sleep(0.2)
    assert not task.done()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert opened[0].closed
