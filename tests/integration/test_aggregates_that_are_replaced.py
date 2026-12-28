"""Aggregates that are never changed but replaced, in memory and as snapshots, and what a save tells about events."""

import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack
from typing import Any, Self
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ChangeSet,
    DocumentSession,
    DocumentStore,
    SessionListener,
    SnapshotLifecycle,
    StoreOptions,
    applies,
    fields,
)
from tests.compliance.test_write_cache import RecordingCache
from tests.database import MartenDatabases

type OpenStore = Callable[..., Awaitable[DocumentStore]]


class Began(BaseModel):
    pass


class Counted(BaseModel):
    by: int = 1


class Tally(BaseModel, frozen=True):
    id: UUID
    count: int = 0
    version: int = 0

    @applies
    def counted(self, event: Counted) -> Self:
        return self.model_copy(update={"count": self.count + event.by})


class Watcher(SessionListener):
    def __init__(self) -> None:
        self.changes: list[ChangeSet] = []

    async def after_commit(self, session: DocumentSession, changes: ChangeSet) -> None:  # noqa: ARG002
        self.changes.append(changes)


@pytest.fixture
async def open_store(marten_databases: MartenDatabases) -> AsyncIterator[OpenStore]:
    async with AsyncExitStack[Any]() as stack:

        async def open_one(cache: RecordingCache | None = None) -> DocumentStore:
            options = StoreOptions(schema=f"replaced_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
            if cache is not None:
                options = StoreOptions(
                    schema=options.schema, auto_create=options.auto_create, aggregate_write_cache=cache
                )
            store = DocumentStore(marten_databases.empty(), options)
            store.events.register(Began)
            store.projections.snapshot(Tally, SnapshotLifecycle.INLINE)
            if cache is not None:
                store.events.cache_for_writing(Tally)
            return await stack.enter_async_context(store)

        yield open_one


async def count(store: DocumentStore, stream: UUID) -> tuple[Tally | None, int | None]:
    """Counts once more. Returns what was there before."""
    async with store.lightweight_session() as session:
        fetched = await session.events.fetch_for_writing(Tally, stream)
        fetched.append(Counted())
        await session.save_changes()
        return fetched.aggregate, fetched.starting_version


@pytest.mark.baseline(
    "EventSourcingTests.aggregate_write_cache_session.inline_write_back_is_the_projected_instance_when_apply_returns_a_new_one",
)
@pytest.mark.parametrize("cached", [False, True])
async def test_the_cache_saves_reading_the_snapshot(
    open_store: OpenStore, caplog: pytest.LogCaptureFixture, *, cached: bool
) -> None:
    cache = RecordingCache() if cached else None
    store, stream = await open_store(cache), uuid4()
    async with store.lightweight_session() as session:
        session.events.start_stream(stream, Counted(by=5))
        await session.save_changes()
    assert await count(store, stream) == (Tally(id=stream, count=5, version=1), 1)
    with caplog.at_level(logging.DEBUG, "pymarten.sql"):
        assert await count(store, stream) == (Tally(id=stream, count=6, version=2), 2)
    statements = [record.getMessage().lower() for record in caplog.records]
    reads = [text for text in statements if "mt_doc_tally" in text and "insert into" not in text and "select" in text]
    # Saving reads it as well, in its transaction. So the snapshot only depends on what is stored, not on the cache.
    assert len(reads) == (1 if cached else 2), statements
    assert cache is None or cache.hits == 1
    async with store.query_session() as query:
        assert await query.load(Tally, stream) == Tally(id=stream, count=7, version=3)


@pytest.mark.baseline("EventSourcingTests.event_type_regressions.TestRecordAggregation")
async def test_a_frozen_snapshot(open_store: OpenStore) -> None:
    store, stream = await open_store(), uuid4()
    async with store.lightweight_session() as session:
        session.events.append(stream, Began())
        session.events.append(stream, Counted(by=3))
        await session.save_changes()
        assert await session.load(Tally, stream) == Tally(id=stream, count=3, version=2)


@pytest.mark.baseline(
    "EventSourcingTests.capturing_event_versions_on_existing_streams_after_append.running_synchronously"
)
async def test_versions_after_a_save(open_store: OpenStore) -> None:
    store, stream, watcher = await open_store(), uuid4(), Watcher()
    for number in range(3):
        async with store.lightweight_session(listeners=[watcher]) as session:
            session.events.append(stream, Counted(), Counted(by=2))
            await session.save_changes()
        events = watcher.changes[number].events
        assert [event.version for event in events] == [2 * number + 1, 2 * number + 2]
        assert 0 < events[0].sequence < events[1].sequence


async def test_changes_that_the_cache_does_not_know(open_store: OpenStore) -> None:
    """What the same save does to a snapshot by other means is not undone by its projection."""
    store, stream = await open_store(RecordingCache()), uuid4()
    async with store.lightweight_session() as session:
        session.events.start_stream(stream, Counted(by=5))
        await session.save_changes()
    async with store.lightweight_session() as session:
        fetched = await session.events.fetch_for_writing(Tally, stream)
        fetched.append(Counted())
        session.patch(Tally, stream).set(fields(Tally).count, 100)
        await session.save_changes()
        assert await session.load(Tally, stream) == Tally(id=stream, count=101, version=2)
    async with store.lightweight_session() as session:
        fetched = await session.events.fetch_for_writing(Tally, stream)
        fetched.append(Counted())
        session.queue_sql(t"update {store.options.schema:i}.mt_doc_tally set data = jsonb_set(data, '{{Count}}', '7')")
        await session.save_changes()
        assert await session.load(Tally, stream) == Tally(id=stream, count=8, version=3)
