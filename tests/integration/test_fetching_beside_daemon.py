"""Aggregates that are fetched at the very moment at which a daemon stores them."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any
from uuid import uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConcurrencyError,
    DocumentSession,
    DocumentStore,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    applies,
)
from pymarten.events.operations import QueryEventStore
from tests.database import MartenDatabases

REGRESSIONS = "EventSourcingTests.fetch_for_writing_regressions"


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
