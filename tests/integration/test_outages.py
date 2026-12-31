"""A network that swallows everything without breaking connections, as firewalls and failing hosts do."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import suppress
from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace
from typing import Self, cast
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import ConnectionInfo
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DaemonMode,
    DaemonOptions,
    DocumentStore,
    EventRange,
    SnapshotLifecycle,
    StoreOptions,
    Subscription,
    SubscriptionController,
    SubscriptionSession,
    applies,
)
from pymarten.liveness import LOST, CheckedConnection, Lifeline
from tests.database import MartenDatabases


class Ticked(BaseModel):
    pass


class Clock(BaseModel):
    id: UUID
    ticks: int = 0

    @applies
    def on_ticked(self, _: Ticked) -> None:
        self.ticks += 1


class Proxy:
    """Passes everything on, until it `swallows` what goes through the connections that exist."""

    def __init__(self, host: str, port: int) -> None:
        self._target = host, port
        self._connections: list[asyncio.Event] = []
        self._tasks: set[asyncio.Task[None]] = set()
        self.is_down = False
        """Whether new connections lead nowhere, too."""

    async def __aenter__(self) -> Self:
        self._server = await asyncio.start_server(self._accept, "127.0.0.1", 0)
        self.port: int = self._server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *_: object) -> None:
        self._server.close()
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    def swallow(self) -> int:
        count = len(self._connections)
        for swallowed in self._connections:
            swallowed.set()
        self._connections.clear()
        return count

    def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.create_task(self._relay(reader, writer))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _relay(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        swallowed = asyncio.Event()
        if self.is_down:
            swallowed.set()
        self._connections.append(swallowed)
        there, back = await asyncio.open_connection(*self._target)
        try:
            pumps = [asyncio.create_task(self._pump(*ends, swallowed)) for ends in ((reader, back), (there, writer))]
            await asyncio.wait(pumps, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for end in (writer, back):
                end.close()
            if swallowed in self._connections:
                self._connections.remove(swallowed)

    @staticmethod
    async def _pump(source: asyncio.StreamReader, to: asyncio.StreamWriter, swallowed: asyncio.Event) -> None:
        with suppress(ConnectionError):
            while data := await source.read(65536):
                if not swallowed.is_set():
                    to.write(data)
                    await to.drain()


@pytest.fixture
async def proxy(marten_databases: MartenDatabases) -> AsyncIterator[Proxy]:
    target = conninfo_to_dict(marten_databases.empty())
    async with Proxy(str(target["host"]), int(str(target["port"]))) as proxy:
        yield proxy


OPTIONS = DaemonOptions(
    fast_polling=timedelta(milliseconds=50),
    slow_polling=timedelta(milliseconds=100),
    park_failures=False,
)


class Gate(Subscription):
    """Stands still in the middle of a transaction."""

    def __init__(self) -> None:
        self.reached, self.opened = asyncio.Event(), asyncio.Event()
        self.received: list[int] = []

    async def process_events(self, page: EventRange, _: SubscriptionController, session: SubscriptionSession) -> None:
        self.reached.set()
        await self.opened.wait()
        await session.query(Clock).count()
        self.received += [event.sequence for event in page.events]


class World:
    """A store behind the proxy, and one with a direct connection to the same database."""

    def __init__(self, conninfo: str, store: DocumentStore, direct: DocumentStore) -> None:
        self.conninfo, self.store, self.direct = conninfo, store, direct
        self.stream = uuid4()
        self.gate = Gate()
        for each in (store, direct):
            each.projections.snapshot(Clock, SnapshotLifecycle.ASYNC)

    async def tick(self) -> None:
        async with self.direct.lightweight_session() as session:
            session.events.append(self.stream, Ticked())
            await session.save_changes()

    async def until(self, ticks: int, seconds: float = 30) -> None:
        async with asyncio.timeout(seconds):
            while True:
                async with self.direct.query_session() as session:
                    clock = await session.load(Clock, self.stream)
                if clock is not None and clock.ticks == ticks:
                    return
                await asyncio.sleep(0.05)


@pytest.fixture
async def world(
    marten_databases: MartenDatabases, proxy: Proxy, request: pytest.FixtureRequest
) -> AsyncIterator[World]:
    conninfo = marten_databases.new(StoreOptions())
    patience = timedelta(seconds=getattr(request, "param", 1))
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, check_connections_after=patience)
    through = make_conninfo(conninfo, host="127.0.0.1", port=proxy.port)
    async with DocumentStore(conninfo, options) as direct, DocumentStore(through, options) as store:
        yield World(conninfo, store, direct)


@pytest.mark.baseline(
    "DaemonTests.daemon_lifecycle_regressions.the_high_water_mark_advances_again_after_an_outage_that_hangs_connections"
)
@pytest.mark.parametrize("mode", list(DaemonMode))
@pytest.mark.parametrize("everything", [False, True], ids=["old connections", "every connection"])
async def test_the_daemon_goes_on(world: World, proxy: Proxy, mode: DaemonMode, *, everything: bool) -> None:
    await world.tick()
    async with world.store.projection_daemon(replace(OPTIONS, mode=mode)):
        await world.until(1)
        for ticks in (2, 3):
            assert proxy.swallow() > 0
            proxy.is_down = everything
            await world.tick()
            if everything:
                await asyncio.sleep(4)
                assert proxy.swallow() > 0
                proxy.is_down = False
            await world.until(ticks)


async def test_what_a_lost_session_has_locked_is_free_again(world: World, proxy: Proxy) -> None:
    """The server knows nothing of the outage, so the session would keep its locks and its transaction."""
    world.store.projections.subscribe(world.gate)
    await world.tick()
    async with world.store.projection_daemon(OPTIONS) as daemon, asyncio.timeout(30):
        await world.gate.reached.wait()
        proxy.swallow()
        world.gate.opened.set()
        while world.gate.received != [1]:  # noqa: ASYNC110
            await asyncio.sleep(0.05)
        await world.store.wait_for_non_stale_projection_data(timedelta(seconds=20))
        assert daemon.failures == {}
    left = "select count(*) from pg_stat_activity where datname = current_database() and state like 'idle in%'"
    with psycopg.connect(world.conninfo, autocommit=True) as connection:
        # The server may need a moment to notice that the last connections are closed.
        async with asyncio.timeout(10):
            while connection.execute(left).fetchone() != (0,):  # noqa: ASYNC110
                await asyncio.sleep(0.1)


@pytest.mark.parametrize("world", [0.2], indirect=True)
async def test_waiting_for_others_is_no_outage(world: World, caplog: pytest.LogCaptureFixture) -> None:
    """Such as for a rebuild, which can take hours."""
    await world.tick()
    async with world.store.projection_daemon(OPTIONS) as daemon:
        await world.until(1)
        with psycopg.connect(world.conninfo) as connection:
            connection.execute("select from mt_event_progression where name = 'Clock:All' for update")
            await world.tick()
            await asyncio.sleep(3)
            assert daemon.failures == {}
        await world.until(2, 5)
    assert [record.message for record in caplog.records if record.levelname != "DEBUG"] == []


@pytest.mark.parametrize("work", ["read", "write", "batch"])
async def test_sessions_do_not_wait_forever(world: World, proxy: Proxy, work: str) -> None:
    async def do_it() -> None:
        async with world.store.lightweight_session() as session:
            if work == "write":
                session.events.append(world.stream, Ticked())
                await session.save_changes()
            elif work == "read":
                await session.load(Clock, world.stream)
            else:
                await session.batch(session.events.fetch_stream(world.stream), session.query(Clock).count())

    await do_it()
    proxy.swallow()
    async with asyncio.timeout(60):
        # The others in the pool were lost as well, but nobody has to find out for each of them.
        failures = 0
        while failures < 2:
            try:
                await do_it()
                break
            except psycopg.OperationalError as error:
                assert str(error) == LOST  # noqa: PT017
                failures += 1
        else:
            pytest.fail("no connection was replaced")


async def test_an_answer_that_takes_long_still_counts(world: World) -> None:
    async with world.store.lightweight_session() as session:
        await session.query(Clock).count()
    lifeline = Lifeline(world.conninfo, timedelta(seconds=0.5))
    async with await lifeline.connect() as connection:
        cursor = await connection.execute("select 1 from pg_sleep(3)")
        assert await cursor.fetchall() == [(1,)]


async def test_waits_share_a_timer_but_not_their_time(
    marten_databases: MartenDatabases, proxy: Proxy, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each wait has all of it, however long ago the timer was started for another one."""
    through = make_conninfo(marten_databases.empty(), host="127.0.0.1", port=proxy.port)
    lifeline, loop = Lifeline(through, timedelta(seconds=1)), asyncio.get_running_loop()
    connection = await lifeline.connect(autocommit=True)
    assert isinstance(connection, CheckedConnection)
    await connection.execute("select 1")
    timer = connection._timer
    assert timer is not None
    for _ in range(3):
        await connection.execute("select 1")
        assert connection._timer is timer
    await asyncio.sleep(0.6)
    proxy.swallow()
    proxy.is_down = True
    start, checked = loop.time(), list[float]()

    async def is_working(_: CheckedConnection) -> bool:
        checked.append(loop.time() - start)
        return False

    monkeypatch.setattr(lifeline, "is_working", is_working)
    async with asyncio.timeout(10):
        with pytest.raises(psycopg.OperationalError, match=LOST):
            await connection.execute("select 1")
    assert len(checked) == 1
    assert 0.95 < checked[0] < 1.5
    await connection.close()


async def test_a_wait_after_a_pause_is_looked_after(marten_databases: MartenDatabases, proxy: Proxy) -> None:
    """The timer ends when nothing waits, and the next wait starts it again."""
    through = make_conninfo(marten_databases.empty(), host="127.0.0.1", port=proxy.port)
    connection = await Lifeline(through, timedelta(seconds=0.5)).connect(autocommit=True)
    assert isinstance(connection, CheckedConnection)
    await asyncio.sleep(0.7)
    assert connection._timer is None
    await connection.execute("select 1")
    assert connection._timer is not None
    proxy.swallow()
    async with asyncio.timeout(10):
        with pytest.raises(psycopg.OperationalError, match=LOST):
            await connection.execute("select 1")
    await connection.close()


async def test_a_closed_connection_leaves_no_timer(marten_databases: MartenDatabases) -> None:
    connection = await Lifeline(marten_databases.empty(), timedelta(hours=1)).connect()
    assert isinstance(connection, CheckedConnection)
    await connection.execute("select 1")
    timer = connection._timer
    assert timer is not None
    await connection.close()
    assert timer.cancelled()
    assert connection._timer is None


async def test_a_pooler_hides_whose_session_it_is(marten_databases: MartenDatabases) -> None:
    """Its connections have process ids of their own, and share the sessions of the database."""
    lifeline = Lifeline(marten_databases.empty(), timedelta(seconds=1))

    class Pooled(CheckedConnection):
        @property
        def info(self) -> ConnectionInfo:
            status = super().info.parameter_status
            return cast("ConnectionInfo", SimpleNamespace(backend_pid=1, parameter_status=status))

    connection = await Pooled.connect(marten_databases.empty())
    async with connection:
        await lifeline.adopt(connection)
        assert connection.lifeline is None
    async with await lifeline.connect() as checked:
        assert isinstance(checked, CheckedConnection)
        assert checked.lifeline is lifeline
        assert not await lifeline.is_working(checked)
    never = Lifeline(marten_databases.empty(), None)
    async with await never.connect() as unchecked:
        assert isinstance(unchecked, CheckedConnection)
        assert unchecked.lifeline is None


def test_connecting_does_not_take_forever_either(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PGCONNECT_TIMEOUT", raising=False)

    def limit(conninfo: str, check_after: float | None = 7.5) -> object:
        after = None if check_after is None else timedelta(seconds=check_after)
        return conninfo_to_dict(Lifeline(conninfo, after).conninfo).get("connect_timeout")

    assert limit("host=a") == "8"
    assert limit("host=a", 0.1) == "2"  # With less, psycopg would wait for two seconds as well.
    assert limit("host=a", None) is None
    assert limit("host=a connect_timeout=60") == "60"
    monkeypatch.setenv("PGCONNECT_TIMEOUT", "60")
    assert limit("host=a") is None
