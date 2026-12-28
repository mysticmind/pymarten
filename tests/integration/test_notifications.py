"""Daemons that hear of new events instead of looking for them."""

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import timedelta

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DaemonOptions,
    DocumentStore,
    NewStream,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    applies,
)
from tests.database import MartenDatabases

WAKEUP = "EventSourcingTests.postgres_listen_notify_wakeup_tests"
RARELY = DaemonOptions(slow_polling=timedelta(minutes=5), fast_polling=timedelta(minutes=5))
LISTENERS = (
    "select pid from pg_stat_activity where datname = current_database() and query = 'listen \"mt_events_appended\"'"
)


class Rang(BaseModel):
    times: int


class Bell(BaseModel):
    id: str
    total: int = 0

    @applies
    def ring(self, event: Rang) -> None:
        self.total += event.times


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.new(None)  # Notifications are for a whole database.


@pytest.fixture
async def store(conninfo: str) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(
        auto_create=AutoCreate.CREATE_OR_UPDATE, stream_identity=StreamIdentity.STRING, notify_daemons=True
    )
    async with DocumentStore(conninfo, options) as store:
        store.projections.snapshot(Bell, SnapshotLifecycle.ASYNC)
        yield store


async def ring(store: DocumentStore, bell: str, times: int = 1) -> None:
    async with store.lightweight_session() as session:
        session.events.append(bell, Rang(times=times))
        await session.save_changes()


async def eventually(condition: Callable[[], Awaitable[bool]]) -> None:
    async with asyncio.timeout(20):
        while not await condition():  # noqa: ASYNC110
            await asyncio.sleep(0.02)


async def heard(store: DocumentStore, bell: str, total: int) -> None:
    async def is_there() -> bool:
        async with store.query_session() as session:
            found = await session.load(Bell, bell)
            return found is not None and found.total == total

    await eventually(is_there)


async def listeners(conninfo: str) -> list[int]:
    async with await psycopg.AsyncConnection.connect(conninfo) as connection:
        return [pid for (pid,) in await (await connection.execute(LISTENERS)).fetchall()]


async def started(store: DocumentStore) -> None:
    """Wait until the daemon has nothing left to do before it looks again."""
    await ring(store, "first")
    await heard(store, "first", 1)
    await asyncio.sleep(0.3)


@pytest.mark.baseline(
    f"{WAKEUP}.wait_async_returns_quickly_when_a_pg_notify_arrives",
    f"{WAKEUP}.daemon_wakes_up_through_pg_notify_when_flag_is_on",
)
async def test_daemons_follow_at_once(store: DocumentStore, conninfo: str) -> None:
    async with store.projection_daemon(RARELY):
        await started(store)
        for total in (1, 2, 3):
            await ring(store, "big")
            await heard(store, "big", total)
        await store.bulk_insert_streams([NewStream(id="many", events=[Rang(times=2), Rang(times=5)])])
        await heard(store, "many", 7)
        assert len(await listeners(conninfo)) == 1
    assert not await listeners(conninfo)


async def test_without_a_connection(store: DocumentStore, conninfo: str, caplog: pytest.LogCaptureFixture) -> None:
    options = DaemonOptions(slow_polling=timedelta(milliseconds=300))
    async with store.projection_daemon(options):
        await started(store)
        [listener] = await listeners(conninfo)
        with caplog.at_level(logging.ERROR, "pymarten.daemon"):
            async with await psycopg.AsyncConnection.connect(conninfo) as connection:
                await connection.execute("select pg_terminate_backend(%s)", (listener,))
            await ring(store, "big", 4)
            await heard(store, "big", 4)

            async def is_back() -> bool:
                return await listeners(conninfo) not in ([], [listener])

            await eventually(is_back)
        assert [record.getMessage() for record in caplog.records] == [
            "The daemon cannot listen for new events. It looks for them regularly instead"
        ]


async def test_nobody_is_told_unless_asked(store: DocumentStore, conninfo: str) -> None:
    async with await psycopg.AsyncConnection.connect(conninfo, autocommit=True) as connection:
        await connection.execute("listen mt_events_appended")
        await ring(store, "one")
        async with store.lightweight_session() as session:
            session.store(Bell(id="document"))
            await session.save_changes()
        async with DocumentStore(conninfo, StoreOptions(stream_identity=StreamIdentity.STRING)) as silent:
            await ring(silent, "two")
        assert [found.payload async for found in connection.notifies(timeout=0.5)] == [""]
