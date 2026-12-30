"""How often a session waits for the database, and that its connections can be used again after anything."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import AsyncConnection, AsyncPipeline, sql
from psycopg.pq import TransactionStatus
from psycopg.waiting import Wait
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    DocumentStore,
    Event,
    NewEvent,
    SessionOptions,
    StoreOptions,
    StreamAlreadyExistsError,
    StreamVersionError,
    TagQuery,
)
from pymarten.liveness import CheckedConnection
from pymarten.statements import WatchedConnection
from tests.database import MartenDatabases


class Named(BaseModel):
    name: str


class Badge(BaseModel):
    id: UUID
    name: str = ""


class Person(BaseModel):
    id: UUID
    name: str

    @classmethod
    def create(cls, named: Event[Named]) -> Person:
        return cls(id=named.stream_id, name=named.data.name)


class Counter(BaseModel):
    id: UUID
    count: int = 0

    @classmethod
    def evolve(cls, counter: Counter | None, event: Event[Named]) -> Counter:
        return cls(id=event.stream_id, count=counter.count + 1 if counter else 1)


@asynccontextmanager
async def opened(databases: MartenDatabases, **settings: Any) -> AsyncGenerator[DocumentStore]:  # noqa: ANN401
    options = StoreOptions(
        schema=f"trips_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, **{"pool_size": 1, **settings}
    )
    async with DocumentStore(databases.empty(), options) as store:
        store.documents.register(Badge)
        yield store


@pytest.fixture
def waits(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """Gets an item for every trip to the database, however fast the answer arrives.

    In a pipeline, a trip is what asks for the answers: a sync, or the results of a cursor before that.
    """
    seen: list[int] = []
    send, sync, fetch = CheckedConnection.wait, AsyncPipeline._enqueue_sync, AsyncPipeline._fetch_gen

    async def wait(self: CheckedConnection, generator: Any, *args: Any, **settings: Any) -> Any:  # noqa: ANN401
        def counted() -> Any:  # noqa: ANN401
            waited = self._pipeline is not None
            try:
                state = next(generator)
                while True:
                    if state == Wait.R and not waited:  # Otherwise, it is still sending.
                        seen.append(1)
                        waited = True
                    state = generator.send((yield state))
            except StopIteration as end:
                return end.value

        return await send(self, counted(), *args, **settings)

    def counted_sync(self: AsyncPipeline) -> None:
        seen.append(1)
        sync(self)

    def counted_fetch(self: AsyncPipeline, *, flush: bool) -> Any:  # noqa: ANN401
        if flush and self.result_queue and self.result_queue[-1] is not None:
            seen.append(1)
        return fetch(self, flush=flush)

    monkeypatch.setattr(AsyncPipeline, "_enqueue_sync", counted_sync)
    monkeypatch.setattr(AsyncPipeline, "_fetch_gen", counted_fetch)
    monkeypatch.setattr(CheckedConnection, "wait", wait)
    return seen


async def test_simple_work_takes_few_trips(marten_databases: MartenDatabases, waits: list[int]) -> None:
    async with opened(marten_databases) as store:
        badge, stream = Badge(id=uuid4(), name="Alice"), uuid4()

        async def store_it() -> None:
            async with store.lightweight_session() as session:
                session.store(badge)
                await session.save_changes()

        async def append() -> None:
            async with store.lightweight_session() as session:
                session.events.append(stream, Named(name="Alice"))
                await session.save_changes()

        async def load() -> None:
            async with store.query_session() as session:
                assert await session.load(Badge, badge.id) == badge

        async def fetch() -> None:
            async with store.query_session() as session:
                assert await session.events.fetch_stream(stream)

        async def count(work: Callable[[], Awaitable[None]]) -> int:
            await work()
            waits.clear()
            await work()
            return len(waits)

        # The other trip is the commit.
        assert [await count(work) for work in (store_it, append, load, fetch)] == [2, 2, 1, 1]


async def test_a_connection_is_as_before_after_errors(marten_databases: MartenDatabases) -> None:
    async with opened(marten_databases) as store:
        stream = uuid4()

        async def check() -> None:
            async with store._pool.connection() as connection:
                assert isinstance(connection, WatchedConnection)
                assert not connection.autocommit
                assert connection.info.transaction_status is TransactionStatus.IDLE

        async with store.lightweight_session() as session:
            session.events.start_stream(stream, Named(name="Alice"))
            await session.save_changes()
        await check()
        async with store.lightweight_session() as session:
            session.events.start_stream(stream, Named(name="Bob"))
            with pytest.raises(StreamAlreadyExistsError):
                await session.save_changes()
        await check()
        async with store.query_session() as reader:
            with pytest.raises(psycopg.errors.DivisionByZero):
                await reader.query_rows(int, t"select 1 / {0}::int")
            assert len(await reader.events.fetch_stream(stream)) == 1
        await check()


async def test_what_fails_later_undoes_the_first_statement(marten_databases: MartenDatabases) -> None:
    async with opened(marten_databases) as store:
        badge = Badge(id=uuid4())

        async def fail(connection: AsyncConnection[Any]) -> None:
            await connection.execute("select 1 / 0")

        async with store.lightweight_session() as session:
            session.store(badge)
            session.add_transaction_participant(fail)
            with pytest.raises(psycopg.errors.DivisionByZero):
                await session.save_changes()
        async with store.query_session() as reader:
            assert await reader.load(Badge, badge.id) is None


@pytest.mark.parametrize("reading", [False, True])
async def test_a_statement_that_is_interrupted(marten_databases: MartenDatabases, *, reading: bool) -> None:
    async with opened(marten_databases) as store:
        badge = Badge(id=uuid4())
        async with store.lightweight_session() as session:
            session.store(badge)
            await session.save_changes()
        table = sql.Identifier(store.options.schema, "mt_doc_badge")

        async def work() -> None:
            async with store.lightweight_session() as session:
                if reading:
                    await session.load(Badge, badge.id)
                else:
                    session.store(Badge(id=badge.id, name="Bob"))
                    await session.save_changes()

        async with await AsyncConnection.connect(store._conninfo) as blocker:
            await blocker.execute(sql.SQL("lock table {}").format(table))
            task = asyncio.create_task(work())
            await asyncio.sleep(0.3)
            assert not task.done()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        # The pool has only one connection, so this is the same, or a new one in its place.
        async with store.query_session() as reader:
            assert await reader.load(Badge, badge.id) == badge
        async with store._pool.connection() as connection:
            assert not connection.autocommit


async def test_a_timeout_still_holds_for_reads(marten_databases: MartenDatabases) -> None:
    async with opened(marten_databases) as store:
        badge = Badge(id=uuid4())
        async with store.lightweight_session() as session:
            session.store(badge)
            await session.save_changes()
        table = sql.Identifier(store.options.schema, "mt_doc_badge")
        async with await AsyncConnection.connect(store._conninfo) as blocker:
            await blocker.execute(sql.SQL("lock table {}").format(table))
            async with store.query_session(options=SessionOptions(timeout=timedelta(milliseconds=100))) as session:
                with pytest.raises(psycopg.errors.QueryCanceled):
                    await session.load(Badge, badge.id)


async def test_many_streams_take_no_more_trips(marten_databases: MartenDatabases, waits: list[int]) -> None:
    async with opened(marten_databases) as store:

        async def count(streams: list[UUID]) -> int:
            waits.clear()
            async with store.lightweight_session() as session:
                for i, stream in enumerate(streams):
                    session.events.start_stream(stream, Named(name=f"{i}a"), Named(name=f"{i}b"))
                await session.save_changes()
            return len(waits)

        await count([uuid4()])
        few, many = [uuid4() for _ in range(2)], [uuid4() for _ in range(40)]
        assert await count(many) <= await count(few) + 2
        async with store.query_session() as reader:
            events = [await reader.events.fetch_stream(stream) for stream in many]
        assert [[event.data.name for event in each] for each in events] == [[f"{i}a", f"{i}b"] for i in range(40)]
        # They were appended in the order in which the session got them.
        sequences = [event.sequence for each in events for event in each]
        assert sequences == list(range(sequences[0], sequences[0] + 80))


@pytest.mark.parametrize("taken", [0, 1, 4])
async def test_one_of_many_streams_fails(marten_databases: MartenDatabases, taken: int) -> None:
    async with opened(marten_databases) as store:
        streams = [uuid4() for _ in range(5)]
        async with store.lightweight_session() as session:
            session.events.start_stream(streams[taken], Named(name="first"))
            await session.save_changes()
        async with store.lightweight_session() as session:
            for stream in streams:
                session.events.start_stream(stream, Named(name="Alice"))
            with pytest.raises(StreamAlreadyExistsError) as caught:
                await session.save_changes()
        assert caught.value.stream_id == streams[taken]
        assert store._tombstones is not None
        await store._tombstones.drain()
        table = sql.Identifier(store.options.schema, "mt_events")
        async with store._pool.connection() as connection:
            query = sql.SQL("select seq_id, type from {} order by seq_id").format(table)
            rows = await (await connection.execute(query)).fetchall()
        # The streams before it had taken a sequence number each. The daemon must not wait for those.
        assert rows == [(1, "named"), *((2 + i, "tombstone") for i in range(taken))]


async def test_one_of_many_streams_has_moved_on(marten_databases: MartenDatabases) -> None:
    async with opened(marten_databases) as store:
        streams = [uuid4() for _ in range(3)]
        async with store.lightweight_session() as session:
            for stream in streams:
                session.events.start_stream(stream, Named(name="Alice"))
            await session.save_changes()
        async with store.lightweight_session() as session:
            for stream in streams:
                (await session.events.fetch_for_writing(Person, stream)).append(Named(name="Bob"))
            async with store.lightweight_session() as other:
                other.events.append(streams[1], Named(name="Carol"))
                await other.save_changes()
            with pytest.raises(StreamVersionError) as caught:
                await session.save_changes()
        assert caught.value.stream_id == streams[1]
        async with store.query_session() as reader:
            assert [len(await reader.events.fetch_stream(stream)) for stream in streams] == [1, 2, 1]


def number(_: None, counter: Counter | None) -> Named:
    return Named(name=str(counter.count if counter else 0))


def rename(name: str, person: Person | None) -> Named | None:
    return Named(name=name) if person is not None and person.name != name else None


async def test_a_command_takes_three_trips(marten_databases: MartenDatabases, waits: list[int]) -> None:
    async with opened(marten_databases) as store:
        stream = uuid4()
        async with store.lightweight_session() as session:
            session.events.start_stream(stream, Named(name="Alice"))
            await session.save_changes()
        await store.decide(Person, stream, rename, "Bob")
        waits.clear()
        result = await store.decide(Person, stream, rename, "Carol")
        assert len(waits) == 3  # What it is based on, the new event, and the commit.
        assert result.current_version == 3


class Room(RootModel[UUID], frozen=True):
    pass


def add_one(room: Room, counter: Counter | None) -> NewEvent[Named]:
    return NewEvent(number(None, counter), tags=[room])


async def test_a_command_by_tags_takes_few_trips(marten_databases: MartenDatabases, waits: list[int]) -> None:
    async with opened(marten_databases) as store:
        store.events.register_tag(Room, "room")
        room = Room(uuid4())
        for _ in range(2):
            await store.decide_by_tags(Counter, TagQuery(room), add_one, room)
        waits.clear()
        await store.decide_by_tags(Counter, TagQuery(room), add_one, room)
        assert len(waits) == 3  # What it is based on, the new event with the checks of its tags, and the commit.
        waits.clear()
        async with store.query_session() as session:
            events = await session.events.query_by_tags(TagQuery(room))
        assert len(waits) == 1
        assert [event.data.name for event in events] == ["0", "1", "2"]


async def test_a_command_by_tags_is_refused_if_the_events_change(marten_databases: MartenDatabases) -> None:
    """As for streams, nobody's event is lost or decided on twice, whichever of the tags it has."""
    async with opened(marten_databases, pool_size=10) as store:
        store.events.register_tag(Room, "room")
        rooms = [Room(uuid4()) for _ in range(3)]

        async def count_up(room: Room) -> None:
            for _ in range(10):
                await store.decide_by_tags(Counter, TagQuery(*rooms), add_one, room, retries=200)

        await asyncio.gather(*(count_up(rooms[i % 3]) for i in range(6)))
        async with store.query_session() as session:
            events = await session.events.query_by_tags(TagQuery(*rooms))
        # Each event tells how many there were when it was decided.
        assert [event.data.name for event in events] == [str(i) for i in range(60)]


async def test_a_command_is_refused_if_the_stream_changes(marten_databases: MartenDatabases) -> None:
    """Whatever arrives while it reads or decides, nobody's event is lost or decided on twice."""
    async with opened(marten_databases, pool_size=10) as store:
        stream = uuid4()
        async with store.lightweight_session() as session:
            session.events.start_stream(stream, Named(name="0"))
            await session.save_changes()

        async def count_up() -> None:
            for _ in range(10):
                await store.decide(Counter, stream, number, None, retries=100)

        await asyncio.gather(*(count_up() for _ in range(6)))
        async with store.query_session() as reader:
            events = await reader.events.fetch_stream(stream)
        # Each event tells how many there were when it was decided.
        assert [event.data.name for event in events] == [str(i) for i in range(61)]
