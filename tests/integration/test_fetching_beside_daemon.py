"""Aggregates that are fetched at the very moment at which a daemon stores them."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import timedelta
from typing import Any
from uuid import uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConcurrencyError,
    DocumentSession,
    DocumentStore,
    SessionOptions,
    SnapshotLifecycle,
    SnapshotWithoutStreamError,
    StoreOptions,
    StreamAlreadyExistsError,
    StreamIdentity,
    applies,
)
from pymarten.documents.query import Reader
from pymarten.errors import StreamLockedError
from pymarten.events.operations import QueryEventStore
from tests.database import MartenDatabases

REGRESSIONS = "EventSourcingTests.fetch_for_writing_regressions"
SAFELY = "EventSourcingTests.async_fetch_reads_in_a_safe_order"
EDGES = "EventSourcingTests.async_fetch_edge_cases"


class Ticked(BaseModel):
    number: int


class Clock(BaseModel):
    id: str
    ticks: list[int] = []

    @applies
    def tick(self, event: Ticked) -> None:
        self.ticks.append(event.number)


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(
        schema=f"beside_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        stream_identity=StreamIdentity.STRING,
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.projections.snapshot(Clock, SnapshotLifecycle.ASYNC)
        yield store


async def tick(store: DocumentStore, *numbers: int) -> None:
    async with store.lightweight_session() as session:
        session.events.append("clock", *(Ticked(number=number) for number in numbers))
        await session.save_changes()


async def latest(session: DocumentSession) -> Clock | None:
    return await session.events.fetch_latest(Clock, "clock")


async def for_writing(session: DocumentSession) -> Clock | None:
    return (await session.events.fetch_for_writing(Clock, "clock")).aggregate


async def exclusively(session: DocumentSession) -> Clock | None:
    return (await session.events.fetch_for_exclusive_writing(Clock, "clock")).aggregate


@pytest.mark.baseline(
    f"{REGRESSIONS}.fetch_latest_is_not_null_when_the_daemon_writes_the_first_snapshot_mid_read",
    f"{REGRESSIONS}.fetch_latest_is_not_stale_when_the_daemon_advances_the_snapshot_mid_read",
    f"{REGRESSIONS}.aggregate_is_not_null_when_the_daemon_writes_the_first_snapshot_mid_fetch_5613",
    f"{REGRESSIONS}.aggregate_is_not_stale_when_the_daemon_advances_the_snapshot_mid_fetch_5613",
)
@pytest.mark.parametrize("fetch", [latest, for_writing, exclusively])
@pytest.mark.parametrize("has_snapshot", [False, True])
async def test_the_daemon_saves_in_between(
    store: DocumentStore,
    monkeypatch: pytest.MonkeyPatch,
    fetch: Callable[[DocumentSession], Awaitable[Clock | None]],
    has_snapshot: bool,
) -> None:
    await tick(store, 1)
    if has_snapshot:
        await store.projection_daemon().catch_up()
    await tick(store, 2, 3)
    fetch_stream, caught_up = QueryEventStore.fetch_stream, 0

    async def after_the_daemon(self: QueryEventStore, *args: Any, **settings: Any) -> object:  # noqa: ANN401
        nonlocal caught_up
        if not caught_up:
            caught_up += 1
            await store.projection_daemon().catch_up()
        return await fetch_stream(self, *args, **settings)

    monkeypatch.setattr(QueryEventStore, "fetch_stream", after_the_daemon)
    async with store.lightweight_session() as session:
        found = await fetch(session)
    assert caught_up == 1
    assert found == Clock(id="clock", ticks=[1, 2, 3])


async def test_many_at_the_same_time(store: DocumentStore) -> None:
    """Whoever saves has seen everything, and whoever reads sees no holes."""
    await tick(store, 1)
    writers = 4

    async def write() -> None:
        for _ in range(15):
            while True:
                async with store.lightweight_session() as session:
                    stream = await session.events.fetch_for_writing(Clock, "clock")
                    assert stream.aggregate is not None
                    stream.append(Ticked(number=len(stream.aggregate.ticks) + 1))
                    try:
                        await session.save_changes()
                    except ConcurrencyError:
                        continue
                break

    async def read(done: asyncio.Event) -> None:
        seen = 0
        while not done.is_set():
            async with store.lightweight_session() as session:
                found = await latest(session)
            assert found is not None
            assert found.ticks == list(range(1, len(found.ticks) + 1))
            assert len(found.ticks) >= seen
            seen = len(found.ticks)

    done = asyncio.Event()
    async with store.projection_daemon() as daemon, asyncio.TaskGroup() as group:
        readers = [group.create_task(read(done)) for _ in range(2)]
        await asyncio.gather(*(write() for _ in range(writers)))
        done.set()
        await asyncio.gather(*readers)
        await daemon.catch_up()
    async with store.query_session() as session:
        assert await session.load(Clock, "clock") == Clock(id="clock", ticks=list(range(1, 15 * writers + 2)))


async def many(session: DocumentSession) -> Clock | None:
    [other, clock] = await session.events.fetch_many_for_writing(Clock, ["other", "clock"])
    assert other.aggregate is None
    return clock.aggregate


async def at_its_version(session: DocumentSession) -> Clock | None:
    return (await session.events.fetch_for_writing(Clock, "clock", expected_version=3)).aggregate


async def as_json(session: DocumentSession) -> str | None:
    return await session.events.fetch_latest_json(Clock, "clock")


async def forget(store: DocumentStore) -> None:
    # Not by emptying the table, which would wait for the transaction of an exclusive fetch.
    async with store.lightweight_session() as session:
        session.delete(Clock, "clock")
        await session.save_changes()


async def catch_up(store: DocumentStore) -> None:
    await store.projection_daemon().catch_up()


def between(
    monkeypatch: pytest.MonkeyPatch, owner: type, name: str, action: Callable[[], Awaitable[None]]
) -> list[str]:
    """Do something once, right after the first call of a method that reads."""
    read, done = getattr(owner, name), list[str]()

    async def and_then(*args: Any, **settings: Any) -> object:  # noqa: ANN401
        found = await read(*args, **settings)
        if not done:
            done.append(name)
            await action()
        return found

    monkeypatch.setattr(owner, name, and_then)
    return done


@pytest.mark.baseline(
    f"{SAFELY}.the_daemon_writes_the_first_snapshot_mid_fetch",
    f"{SAFELY}.the_daemon_advances_a_stale_snapshot_mid_fetch",
    f"{SAFELY}.a_current_snapshot_is_deleted_mid_fetch",
    f"{SAFELY}.a_stale_snapshot_is_deleted_mid_fetch",
)
@pytest.mark.parametrize("fetch", [latest, for_writing, exclusively, many, at_its_version])
@pytest.mark.parametrize("snapshot", [0, 1, 3])
@pytest.mark.parametrize("action", [catch_up, forget])
@pytest.mark.parametrize("moment", ["the stream", "the snapshot"])
async def test_the_snapshot_changes_between_two_reads(
    store: DocumentStore,
    monkeypatch: pytest.MonkeyPatch,
    fetch: Callable[[DocumentSession], Awaitable[Clock | None]],
    snapshot: int,
    action: Callable[[DocumentStore], Awaitable[None]],
    moment: str,
) -> None:
    """Whether it goes forward or is deleted, as when a projection is rebuilt, no event is missed or counted twice."""
    for number in (1, 2, 3):
        await tick(store, number)
        if number == snapshot:
            await catch_up(store)
    async with store.lightweight_session() as session:
        if moment == "the stream":
            done = between(monkeypatch, QueryEventStore, "_fetch_stream_row", lambda: action(store))
        else:
            done = between(monkeypatch, Reader, "load", lambda: action(store))
        assert await fetch(session) == Clock(id="clock", ticks=[1, 2, 3])
    # The latest state is read without the stream, unless the snapshot is all there is.
    assert done or (fetch is latest and moment == "the stream" and snapshot < 3)


@pytest.mark.baseline(
    f"{SAFELY}.an_event_is_appended_and_projected_mid_fetch",
    f"{SAFELY}.a_stream_is_started_and_projected_mid_fetch",
    f"{EDGES}.the_stream_handle_from_a_fetch_that_saw_an_append_writes_at_the_newer_version",
)
@pytest.mark.parametrize("before", [0, 3])
async def test_a_stream_grows_between_two_reads(
    store: DocumentStore, monkeypatch: pytest.MonkeyPatch, before: int
) -> None:
    """The decision is based on the stream as it is then, unless it had not been there. Then the save finds out."""
    if before:
        await tick(store, 1, 2, 3)
        await catch_up(store)

    async def grow() -> None:
        await tick(store, 4)
        await catch_up(store)

    async with store.lightweight_session() as session:
        done = between(monkeypatch, QueryEventStore, "_fetch_stream_row", grow)
        stream = await session.events.fetch_for_writing(Clock, "clock")
        assert done
        seen = stream.current_version, stream.aggregate
        assert seen == ((4, Clock(id="clock", ticks=[1, 2, 3, 4])) if before else (0, None))
        stream.append(Ticked(number=5))
        if before:
            await session.save_changes()
        else:
            with pytest.raises((ConcurrencyError, StreamAlreadyExistsError)):
                await session.save_changes()
    async with store.lightweight_session() as session:
        assert await latest(session) == Clock(id="clock", ticks=[1, 2, 3, 4, 5] if before else [4])


@pytest.mark.baseline(
    f"{SAFELY}.a_snapshot_that_outlived_its_stream_is_refused",
    f"{EDGES}.a_snapshot_left_behind_by_delete_all_event_data_is_refused",
    f"{EDGES}.fetch_many_for_writing_refuses_a_snapshot_without_its_stream",
)
@pytest.mark.parametrize("fetch", [latest, for_writing, exclusively, many, as_json])
@pytest.mark.parametrize("cached", [False, True])
async def test_a_snapshot_whose_stream_is_gone(
    store: DocumentStore, fetch: Callable[[DocumentSession], Awaitable[object]], *, cached: bool
) -> None:
    if cached:
        store.events.cache_for_writing(Clock)
    await tick(store, 1, 2, 3)
    await catch_up(store)
    await store.clean.delete_all_event_data()
    async with store.lightweight_session() as session:
        with pytest.raises(SnapshotWithoutStreamError, match="Clock 'clock' exists") as refused:
            await fetch(session)
    assert (refused.value.aggregate_type, refused.value.stream_id) == (Clock, "clock")

    # Without the document, it is a new stream.
    await forget(store)
    async with store.lightweight_session() as session:
        assert await fetch(session) is None


@pytest.mark.baseline(
    f"{EDGES}.a_batch_with_an_exclusive_fetch_refuses_a_snapshot_without_its_stream_and_releases_the_lock"
)
async def test_a_refused_batch_releases_its_lock(store: DocumentStore) -> None:
    await tick(store, 1)
    await catch_up(store)
    await store.clean.delete_all_event_data()
    async with store.lightweight_session() as session:
        session.events.append("held", Ticked(number=1))
        await session.save_changes()
    async with store.lightweight_session() as session:
        with pytest.raises(SnapshotWithoutStreamError):
            await session.batch(session.events.fetch_for_exclusive_writing(Clock, "held"), for_writing(session))
    async with asyncio.timeout(5), store.lightweight_session() as session:
        assert (await session.events.fetch_for_exclusive_writing(Clock, "held")).current_version == 1


@pytest.mark.baseline(f"{EDGES}.a_compacted_stream_is_fetched_whole_while_the_daemon_writes")
@pytest.mark.parametrize("fetch", [latest, for_writing, exclusively])
async def test_a_compacted_stream(
    store: DocumentStore, monkeypatch: pytest.MonkeyPatch, fetch: Callable[[DocumentSession], Awaitable[Clock | None]]
) -> None:
    await tick(store, 1, 2, 3, 4)
    async with store.lightweight_session() as session:
        assert await session.events.compact_stream(Clock, "clock", version=3)
        await session.save_changes()
    await catch_up(store)
    await tick(store, 5)
    async with store.lightweight_session() as session:
        done = between(monkeypatch, Reader, "load", lambda: catch_up(store))
        assert await fetch(session) == Clock(id="clock", ticks=[1, 2, 3, 4, 5])
    assert done


@pytest.mark.baseline(f"{EDGES}.one_of_several_fetches_in_a_batch_with_an_exclusive_one_races_the_daemon")
@pytest.mark.parametrize("moment", ["the stream", "the snapshot"])
async def test_a_batch_beside_the_daemon(store: DocumentStore, monkeypatch: pytest.MonkeyPatch, moment: str) -> None:
    names = ("locked", "writing", "latest")
    async with store.lightweight_session() as session:
        for each in names:
            session.events.append(each, *(Ticked(number=number) for number in (1, 2, 3)))
        await session.save_changes()
    owner, name = (QueryEventStore, "_fetch_stream_row") if moment == "the stream" else (Reader, "load")
    async with store.lightweight_session() as session:
        done = between(monkeypatch, owner, name, lambda: catch_up(store))
        locked, writing, newest = await session.batch(
            session.events.fetch_for_exclusive_writing(Clock, "locked"),
            session.events.fetch_for_writing(Clock, "writing"),
            session.events.fetch_latest(Clock, "latest"),
        )
        assert done
        assert [locked.aggregate, writing.aggregate, newest] == [Clock(id=each, ticks=[1, 2, 3]) for each in names]
        assert (locked.current_version, writing.current_version) == (3, 3)
        async with store.lightweight_session(options=SessionOptions(timeout=timedelta(seconds=0.5))) as other:
            with pytest.raises(StreamLockedError):
                await other.events.fetch_for_exclusive_writing(Clock, "locked")
        locked.append(Ticked(number=4))
        await session.save_changes()
    async with asyncio.timeout(5), store.lightweight_session() as session:
        assert (await session.events.fetch_for_exclusive_writing(Clock, "locked")).current_version == 4
