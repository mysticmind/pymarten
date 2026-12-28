"""Several reads in one round trip. Ports the batched parts of ``FetchLatestCompliance``."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import suppress
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConcurrencyError,
    ConfigurationError,
    DocumentStore,
    SnapshotLifecycle,
    StoreOptions,
    applies,
)
from tests.compliance.widgets import Gadget, Widget, persist
from tests.database import MartenDatabases
from tests.loose import fields

w = fields(Widget)


class Ordered(BaseModel):
    price: int


class Tab(BaseModel):
    id: UUID
    version: int = 0
    total: int = 0

    @applies
    def on_ordered(self, event: Ordered) -> None:
        self.total += event.price


class Proxy:
    """Stands between a store and its database, and counts how often the store waits for an answer."""

    def __init__(self, conninfo: str) -> None:
        database = conninfo_to_dict(conninfo)
        self._target = str(database["host"]), int(str(database["port"]))
        self.conninfo = conninfo
        self.trips = 0
        self._writers: list[asyncio.StreamWriter] = []

    async def __aenter__(self) -> str:
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        return make_conninfo(self.conninfo, host="127.0.0.1", port=self._server.sockets[0].getsockname()[1])

    async def __aexit__(self, *_: object) -> None:
        self._server.close()
        for writer in self._writers:
            writer.close()

    async def go_down(self) -> None:
        """Drop all connections, and accept no others."""
        self._port = self._server.sockets[0].getsockname()[1]
        await self.__aexit__()
        self._writers.clear()

    async def come_back(self) -> None:
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", self._port)

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        database_reader, database_writer = await asyncio.open_connection(*self._target)
        self._writers += [writer, database_writer]
        asked = False

        async def forward(source: asyncio.StreamReader, target: asyncio.StreamWriter, *, question: bool) -> None:
            nonlocal asked
            with suppress(ConnectionError):
                while data := await source.read(65536):
                    self.trips += question and not asked
                    asked = question
                    target.write(data)
                    await target.drain()
            target.close()

        await asyncio.gather(
            forward(reader, database_writer, question=True), forward(database_reader, writer, question=False)
        )


@pytest.fixture
def proxy(marten_databases: MartenDatabases) -> Proxy:
    return Proxy(marten_databases.new(StoreOptions()))


@pytest.fixture
async def store(proxy: Proxy) -> AsyncIterator[DocumentStore]:
    async with proxy as conninfo, DocumentStore(conninfo, StoreOptions(auto_create=AutoCreate.CREATE_ONLY)) as store:
        store.projections.snapshot(Tab, SnapshotLifecycle.ASYNC)
        yield store


async def a_tab(store: DocumentStore, *prices: int) -> UUID:
    async with store.lightweight_session() as session:
        stream = session.events.start_stream(None, *(Ordered(price=price) for price in prices))
        await session.save_changes()
    assert isinstance(stream, UUID)
    return stream


async def test_all_kinds_of_reads(store: DocumentStore, proxy: Proxy) -> None:
    widgets = [Widget(name=f"w{i}", weight=i) for i in range(3)]
    await persist(store, *widgets, Gadget(id="g", kind="k"))
    tab = await a_tab(store, 4)

    def reads(session: Any) -> list[Any]:  # noqa: ANN401
        return [
            session.load(Widget, widgets[0].id),
            session.load(Widget, uuid4()),
            session.load_many(Gadget, ["g"]),
            session.query(Widget).where(w.weight > 0).order_by(w.weight).to_list(),
            session.query(Widget).count(),
            session.query(Widget).select(w.name).order_by(w.name.desc()).first(),
            session.query_sql(Widget, t"where d.data ->> 'Name' = {'w1'}"),
            session.check_exists(Widget, widgets[1].id),
            session.check_exists(Gadget, "other"),
            session.events.fetch_stream_state(tab),
            session.events.query_all_raw_events().count(),
        ]

    async with store.query_session() as session:
        one_by_one = [await read for read in reads(session)]
        proxy.trips = 0
        [await read for read in reads(session)]
        apart, proxy.trips = proxy.trips, 0
        assert await session.batch(*reads(session)) == tuple(one_by_one)
        together, proxy.trips = proxy.trips, 0
        assert await session.batch() == ()
    assert one_by_one[:5] == [widgets[0], None, [Gadget(id="g", kind="k")], widgets[1:], 3]
    assert one_by_one[5:9] == ["w2", [widgets[1]], True, False]
    assert apart >= 11
    assert together <= 6  # however many reads there are: the queries, and what ends the transaction


@pytest.mark.compliance(
    *(
        f"{key}{kind}FetchLatestCompliance.one_batch_answers_fetch_latest_for_several_streams"
        for key in ("", "StringKeyed")
        for kind in ("", "Live", "Async")
    )
)
@pytest.mark.compliance(
    *(
        f"{key}AsyncFetchLatestCompliance.a_batched_fetch_latest_on_an_async_aggregate_{place}_in_its_batch"
        for key in ("", "StringKeyed")
        for place in ("first", "after_other_items")
    )
)
async def test_aggregates(store: DocumentStore, proxy: Proxy) -> None:
    first, second = await a_tab(store, 4), await a_tab(store, 1, 5)
    await store.projection_daemon().catch_up()
    async with store.query_session() as session:
        await session.events.fetch_latest(Tab, first)
        proxy.trips = 0
        tabs = await session.batch(*(session.events.fetch_latest(Tab, stream) for stream in (first, uuid4(), second)))
        assert proxy.trips <= 6
    assert tabs == (Tab(id=first, version=1, total=4), None, Tab(id=second, version=2, total=6))

    async with store.lightweight_session() as session:
        session.events.append(first, Ordered(price=3))  # which the daemon does not know
        await session.save_changes()
        for _ in range(2):
            latest, count, again = await session.batch(
                session.events.fetch_latest(Tab, first),
                session.query(Tab).count(),
                session.events.fetch_latest(Tab, first),
            )
            assert latest == again == Tab(id=first, version=2, total=7)
            assert count == 2


async def test_fetching_for_writing(store: DocumentStore) -> None:
    first, second = await a_tab(store, 4), await a_tab(store, 5)
    async with store.lightweight_session() as session, store.lightweight_session() as other:
        one, two = await session.batch(
            session.events.fetch_for_writing(Tab, first), session.events.fetch_for_writing(Tab, second)
        )
        one.append(Ordered(price=1))
        two.append(Ordered(price=1))
        other.events.append(second, Ordered(price=1))
        await other.save_changes()
        with pytest.raises(ConcurrencyError):
            await session.save_changes()


async def test_an_exclusive_stream_stays_locked(store: DocumentStore, proxy: Proxy) -> None:
    stream = await a_tab(store, 4)

    def is_locked() -> bool:
        with psycopg.connect(proxy.conninfo) as connection:
            return not connection.execute(
                "select from mt_streams where id = %s for update skip locked", (stream,)
            ).fetchall()

    async with store.lightweight_session() as session:
        fetched, count = await session.batch(
            session.events.fetch_for_exclusive_writing(Tab, stream), session.query(Widget).count()
        )
        assert (fetched.starting_version, count, is_locked()) == (1, 0, True)
        assert await session.batch(session.query(Widget).count()) == (0,)
        assert is_locked()
        fetched.append(Ordered(price=1))
        await session.save_changes()
        assert not is_locked()


async def test_an_error(store: DocumentStore) -> None:
    """The error is that of the query that failed. The session can go on."""
    await persist(store, widget := Widget())
    async with store.lightweight_session() as session:
        with pytest.raises(psycopg.errors.DivisionByZero):
            await session.batch(
                session.load(Widget, widget.id),
                session.query_sql(Widget, t"where 1 / {0}::int = 1"),
                session.load(Widget, widget.id),
            )
        with pytest.raises(ConfigurationError, match="is not an id"):
            await session.batch(session.load(Widget, widget.id), session.load(Widget, "a"))
        assert await session.batch(session.load(Widget, widget.id)) == (widget,)
        assert await session.load(Widget, widget.id) == widget


async def test_the_error_of_a_later_read(store: DocumentStore) -> None:
    """A read that starts after the failure is skipped, but that is not what went wrong."""
    async with store.query_session() as session:
        await session.query(Widget).count()

        async def late() -> int:
            await asyncio.sleep(0.05)
            return await session.query(Widget).count()

        with pytest.raises(psycopg.errors.DivisionByZero):
            await session.batch(late(), session.query_sql(Widget, t"where 1 / {0}::int = 1"))


async def test_more_reads_take_no_more_trips(store: DocumentStore, proxy: Proxy) -> None:
    async with store.query_session() as session:
        await session.check_exists(Widget, uuid4())
        trips = []
        for count in (1, 2, 10):
            proxy.trips = 0
            await session.batch(*(session.check_exists(Widget, uuid4()) for _ in range(count)))
            trips.append(proxy.trips)
    assert max(trips) <= trips[0] + 1


async def test_a_batch_is_for_reading(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        session.store(widget := Widget())
        with pytest.raises(ConfigurationError, match="for reading"):
            await session.batch(session.save_changes())
        with pytest.raises(ConfigurationError, match="another"):
            await session.batch(session.batch())
        await session.save_changes()
        assert await session.check_exists(Widget, widget.id)


async def test_many_sessions(store: DocumentStore) -> None:
    """Connections go back to the pool, which has fewer than there are sessions."""
    await persist(store, *(widgets := [Widget() for _ in range(20)]))

    async def read(widget: Widget) -> None:
        async with store.query_session() as session:
            for _ in range(5):
                assert await session.batch(session.load(Widget, widget.id), session.check_exists(Widget, uuid4())) == (
                    widget,
                    False,
                )

    await asyncio.wait_for(asyncio.gather(*map(read, widgets)), 20)
