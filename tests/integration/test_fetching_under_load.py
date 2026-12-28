"""Fetching while others write, read and move the snapshot, as in ``async_fetch_under_concurrent_writes``."""

import asyncio
import itertools
import json
import random
from collections.abc import Callable
from enum import Enum, auto
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    ConcurrencyError,
    DocumentSession,
    DocumentStore,
    Event,
    EventStream,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    applies,
)
from tests.database import MartenDatabases

WRITERS, APPENDS, READERS = 4, 10, 2


class Tick(BaseModel):
    writer: int


class TallyId(RootModel[UUID]):
    model_config = {"frozen": True}


class Tally(BaseModel):
    seen: list[int] = []

    @applies
    def tick(self, event: Event[Tick]) -> None:
        self.seen.append(event.version)


class GuidTally(Tally):
    id: UUID


class StringTally(Tally):
    id: str


class TypedTally(Tally):
    id: TallyId


class Movement(Enum):
    DAEMON = auto()
    DAEMON_AND_CACHE = auto()
    REWOUND_AND_DELETED = auto()
    LIVE_WITH_CACHE = auto()


async def for_writing[T: Tally](session: DocumentSession, kind: type[T], own: Any, other: Any) -> list[EventStream[T]]:  # noqa: ANN401, ARG001
    return [await session.events.fetch_for_writing(kind, own)]


async def exclusively[T: Tally](session: DocumentSession, kind: type[T], own: Any, other: Any) -> list[EventStream[T]]:  # noqa: ANN401, ARG001
    return [await session.events.fetch_for_exclusive_writing(kind, own)]


async def batched[T: Tally](session: DocumentSession, kind: type[T], own: Any, other: Any) -> list[EventStream[T]]:  # noqa: ANN401
    events = session.events
    return list(await session.batch(events.fetch_for_writing(kind, own), events.fetch_for_writing(kind, other)))


async def many[T: Tally](session: DocumentSession, kind: type[T], own: Any, other: Any) -> list[EventStream[T]]:  # noqa: ANN401
    return await session.events.fetch_many_for_writing(kind, [own, other])


async def latest(session: DocumentSession, kind: type[Tally], own: Any) -> Tally | None:  # noqa: ANN401
    return await session.events.fetch_latest(kind, own)


async def latest_json(session: DocumentSession, kind: type[Tally], own: Any) -> Tally | None:  # noqa: ANN401
    text = await session.events.fetch_latest_json(kind, own)
    return Tally(seen=json.loads(text)["Seen"]) if text else None


async def batched_latest(session: DocumentSession, kind: type[Tally], own: Any) -> Tally | None:  # noqa: ANN401
    [found] = await session.batch(session.events.fetch_latest(kind, own))
    return found


WRITES = [for_writing, exclusively, batched, many]
READS = [latest, latest_json, batched_latest]


def check(found: Tally | None, at_least: int, version: int | None = None) -> None:
    assert found is not None, "no aggregate for a stream that has events"
    assert found.seen == list(range(1, len(found.seen) + 1)), "an event is missing, or was applied twice"
    assert version is None or version == len(found.seen)
    assert len(found.seen) >= at_least, "something that had been saved was not seen"


@pytest.mark.baseline("EventSourcingTests.async_fetch_under_concurrent_writes.no_event_is_lost_or_applied_twice")
@pytest.mark.parametrize("movement", Movement)
@pytest.mark.parametrize(
    ("kind", "new_id"),
    [(GuidTally, uuid4), (StringTally, lambda: f"tally-{uuid4()}"), (TypedTally, uuid4)],
)
async def test_no_event_is_lost_or_applied_twice(
    marten_databases: MartenDatabases, movement: Movement, kind: type[Tally], new_id: Callable[[], Any]
) -> None:
    conninfo = marten_databases.empty()
    options = StoreOptions(
        schema=f"load_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        stream_identity=StreamIdentity.STRING if kind is StringTally else StreamIdentity.GUID,
    )
    async with DocumentStore(conninfo, options) as store:
        if movement is Movement.LIVE_WITH_CACHE:
            store.projections.live_stream_aggregation(kind)
        else:
            store.projections.snapshot(kind, SnapshotLifecycle.ASYNC)
        if movement in {Movement.DAEMON_AND_CACHE, Movement.LIVE_WITH_CACHE}:
            store.events.cache_for_writing(kind)
        await store.storage.apply_all_configured_changes_to_database()
        ids = [new_id(), new_id()]
        for each in ids:
            async with store.lightweight_session() as session:
                session.events.start_stream(each, Tick(writer=-1))
                await session.save_changes()
        saved, done, rewinds = [1, 1], asyncio.Event(), 0

        async def write(writer: int) -> None:
            attempts = itertools.count(writer)
            for number in range(APPENDS):
                target = (writer + number) % 2
                while True:
                    fetch = WRITES[next(attempts) % len(WRITES)]
                    before = [saved[target], saved[1 - target]]
                    try:
                        async with store.lightweight_session() as session:
                            streams = await fetch(session, kind, ids[target], ids[1 - target])
                            for stream, at_least in zip(streams, before, strict=False):
                                check(stream.aggregate, at_least, stream.current_version)
                            version = streams[0].current_version or 0  # Saving changes it.
                            session.events.append(ids[target], Tick(writer=writer))
                            await session.save_changes()
                    except ConcurrencyError:
                        continue  # Another one was faster.
                    saved[target] = max(saved[target], version + 1)
                    break

        async def read(reader: int) -> None:
            for attempt in itertools.count(reader):
                if done.is_set():
                    return
                target = attempt % 2
                at_least = saved[target]
                async with store.lightweight_session() as session:
                    check(await READS[attempt % len(READS)](session, kind, ids[target]), at_least)

        async def rewind() -> None:
            nonlocal rewinds
            table, choose = f"{options.schema}.mt_doc_{kind.__name__.lower()}", random.Random(17)  # noqa: S311
            write_snapshot = f"""
                insert into {table} (id, data, mt_version, mt_dotnet_type)
                select %(id)s, jsonb_build_object('Id', %(text)s::text, 'Seen', jsonb_agg(n)), %(version)s, ''
                from generate_series(1, %(version)s) n
                on conflict (id) do update set data = excluded.data, mt_version = excluded.mt_version
            """  # noqa: S608
            async with await psycopg.AsyncConnection.connect(conninfo, autocommit=True) as connection:
                while not done.is_set():
                    target = choose.randrange(2)
                    own = ids[target]
                    if choose.randrange(3):
                        values = {"id": own, "text": str(own), "version": choose.randint(1, saved[target])}
                        await connection.execute(write_snapshot.encode(), values)
                    else:
                        await connection.execute(f"delete from {table} where id = %s".encode(), (own,))  # noqa: S608
                    rewinds += 1
                    await asyncio.sleep(choose.randint(2, 8) / 1000)

        async def write_all() -> None:
            async with asyncio.TaskGroup() as writers:
                for writer in range(WRITERS):
                    writers.create_task(write(writer))
            done.set()

        async def run() -> None:
            async with asyncio.timeout(90), asyncio.TaskGroup() as group:
                group.create_task(write_all())
                for reader in range(READERS):
                    group.create_task(read(reader))
                if movement is Movement.REWOUND_AND_DELETED:
                    group.create_task(rewind())

        if movement in {Movement.DAEMON, Movement.DAEMON_AND_CACHE}:
            async with store.projection_daemon():
                await run()
            await store.projection_daemon().catch_up()
        else:
            await run()

        assert (rewinds > 0) is (movement is Movement.REWOUND_AND_DELETED)
        assert sum(saved) == 2 + WRITERS * APPENDS
        for own, other, version in ((ids[0], ids[1], saved[0]), (ids[1], ids[0], saved[1])):
            for fetch in WRITES:
                async with store.lightweight_session() as session:
                    stream = (await fetch(session, kind, own, other))[0]
                    check(stream.aggregate, version, version)
            for read_latest in READS:
                async with store.lightweight_session() as session:
                    found = await read_latest(session, kind, own)
                    check(found, version, version)
