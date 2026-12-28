"""When a save writes several streams, the error is about the one that is to blame."""

from collections.abc import AsyncIterator
from uuid import uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DocumentStore,
    SessionOptions,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    applies,
)
from pymarten.errors import StreamAlreadyExistsError, StreamVersionError
from tests.database import MartenDatabases

BLAME = "EventSourcingTests.Bug_5914_batch_exception_attribution"


class Added(BaseModel):
    number: int


class Total(BaseModel):
    id: str
    sum: int = 0

    @applies
    def add(self, event: Added) -> None:
        self.sum += event.number


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(
        schema=f"conflicts_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        stream_identity=StreamIdentity.STRING,
    )
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.projections.snapshot(Total, SnapshotLifecycle.INLINE)
        yield store


async def add(store: DocumentStore, *streams: str) -> None:
    async with store.lightweight_session() as session:
        for stream in streams:
            session.events.append(stream, Added(number=1))
        await session.save_changes()


@pytest.mark.baseline(
    f"{BLAME}.a_conflict_behind_a_new_stream_is_the_fetched_streams_concurrency_exception",
    f"{BLAME}.a_conflict_ahead_of_a_new_stream_is_the_fetched_streams_concurrency_exception",
    f"{BLAME}.every_connection_lifetime_attributes_the_conflict_to_the_fetched_stream",
)
@pytest.mark.parametrize("new_first", [False, True])
@pytest.mark.parametrize("new", ["a-new", "z-new"])
@pytest.mark.parametrize("own_connection", [False, True])
async def test_a_version_that_is_not_expected(
    store: DocumentStore, new_first: bool, new: str, own_connection: bool
) -> None:
    await add(store, "known", "other")
    async with await psycopg.AsyncConnection.connect(store._conninfo) as connection:
        await connection.execute("select 1")
        options = SessionOptions(connection=connection) if own_connection else None
        async with store.lightweight_session(options=options) as session:
            if new_first:
                session.events.start_stream(new, Added(number=1))
            stream = await session.events.fetch_for_writing(Total, "known")
            stream.append(Added(number=5))
            session.events.append("other", Added(number=5))
            if not new_first:
                session.events.start_stream(new, Added(number=1))
            await add(store, "known")
            with pytest.raises(StreamVersionError) as caught:
                await session.save_changes()
        assert (caught.value.stream_id, caught.value.expected, caught.value.actual) == ("known", 1, 2)
    async with store.query_session() as query:
        assert await query.events.fetch_stream_state(new) is None
        other = await query.load(Total, "other")
        assert other is not None
        assert other.sum == 1


@pytest.mark.baseline(
    f"{BLAME}.a_duplicate_start_behind_a_new_stream_is_a_collision_on_the_duplicate",
    f"{BLAME}.a_duplicate_start_ahead_of_a_new_stream_is_a_collision_on_the_duplicate",
)
@pytest.mark.parametrize("new_first", [False, True])
@pytest.mark.parametrize("new", ["a-new", "z-new"])
async def test_a_stream_that_exists(store: DocumentStore, new_first: bool, new: str) -> None:
    await add(store, "known")
    async with store.lightweight_session() as session:
        for stream in [new, "known"] if new_first else ["known", new]:
            session.events.start_stream(stream, Added(number=1))
        with pytest.raises(StreamAlreadyExistsError) as caught:
            await session.save_changes()
    assert caught.value.stream_id == "known"
    async with store.query_session() as query:
        assert await query.events.fetch_stream_state(new) is None
