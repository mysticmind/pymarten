"""Fetching a stream within a transaction of the application, or in a batch, while the daemon is at work."""

from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import IsolationLevel
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    DocumentSession,
    DocumentStore,
    EventStream,
    SessionOptions,
    SnapshotLifecycle,
    StoreOptions,
    applies,
)
from pymarten.documents.query import Reader
from tests.database import MartenDatabases

FETCH = "EventSourcingTests.fetch_for_writing_regressions"


class A(BaseModel):
    pass


class B(BaseModel):
    pass


class C(BaseModel):
    pass


class Counts(BaseModel):
    id: UUID
    a: int = 0
    b: int = 0
    c: int = 0

    @applies
    def on_a(self, _: A) -> None:
        self.a += 1

    @applies
    def on_b(self, _: B) -> None:
        self.b += 1

    @applies
    def on_c(self, _: C) -> None:
        self.c += 1


class Note(BaseModel):
    id: UUID = Field(default_factory=uuid4)


type Fetch = Callable[[DocumentSession, UUID], Awaitable[EventStream[Counts]]]


async def plainly(session: DocumentSession, stream: UUID) -> EventStream[Counts]:
    return await session.events.fetch_for_writing(Counts, stream)


async def at_its_version(session: DocumentSession, stream: UUID) -> EventStream[Counts]:
    return await session.events.fetch_for_writing(Counts, stream, expected_version=3)


async def exclusively(session: DocumentSession, stream: UUID) -> EventStream[Counts]:
    return await session.events.fetch_for_exclusive_writing(Counts, stream)


def batched(fetch: Fetch) -> Fetch:
    async def together(session: DocumentSession, stream: UUID) -> EventStream[Counts]:
        count, found = await session.batch(session.query(Note).count(), fetch(session, stream))
        assert count == 0
        return found

    return together


FETCHES = {
    "plain": plainly,
    "at its version": at_its_version,
    "exclusive": exclusively,
    "batched": batched(plainly),
    "batched at its version": batched(at_its_version),
    "batched exclusive": batched(exclusively),
}
fetches = pytest.mark.parametrize("fetch", FETCHES.values(), ids=FETCHES)


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


@pytest.fixture
async def store(conninfo: str) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"fetching_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(conninfo, options) as store:
        store.projections.snapshot(Counts, SnapshotLifecycle.ASYNC)
        store.events.register(A, B, C)
        yield store


async def append(store: DocumentStore, stream: UUID, *events: BaseModel) -> None:
    async with store.lightweight_session() as session:
        session.events.append(stream, *events)
        await session.save_changes()


@pytest.fixture
async def stream(store: DocumentStore) -> UUID:
    stream = uuid4()
    await append(store, stream, A(), B(), C())
    return stream


@pytest.mark.baseline(
    f"{FETCH}.the_batched_expected_version_fetch_shares_one_snapshot_too",
    f"{FETCH}.the_non_version_overload_is_already_correct",
    f"{FETCH}.aggregate_is_not_null_when_the_daemon_writes_the_first_snapshot_mid_fetch",
    f"{FETCH}.aggregate_is_not_stale_when_the_daemon_advances_the_snapshot_mid_fetch",
    f"{FETCH}.the_batched_exclusive_fetch_answers_rightly_when_the_daemon_writes_mid_fetch",
)
@fetches
@pytest.mark.parametrize("has_snapshot", [False, True])
async def test_the_daemon_writes_after_the_snapshot_was_read(
    store: DocumentStore, monkeypatch: pytest.MonkeyPatch, fetch: Fetch, *, has_snapshot: bool
) -> None:
    stream = uuid4()
    await append(store, stream, A())
    if has_snapshot:
        await store.projection_daemon().catch_up()
    await append(store, stream, B(), C())
    load, calls = Reader.load, 0

    async def and_then(*args: Any, **settings: Any) -> object:  # noqa: ANN401
        nonlocal calls
        found = await load(*args, **settings)
        calls += 1
        if calls == 1:
            await store.projection_daemon().catch_up()
        return found

    monkeypatch.setattr(Reader, "load", and_then)
    async with store.lightweight_session() as session:
        found = await fetch(session, stream)
        assert calls
        assert (found.current_version, found.aggregate) == (3, Counts(id=stream, a=1, b=1, c=1))


@pytest.mark.baseline(
    f"{FETCH}.a_session_transaction_begun_by_the_caller_survives_a_fetch",
    f"{FETCH}.an_ambient_transaction_scope_survives_a_fetch",
    f"{FETCH}.a_batched_fetch_inside_a_caller_owned_transaction_need_not_be_first",
    f"{FETCH}.a_caller_at_repeatable_read_gets_one_snapshot_without_marten_emitting_anything",
)
@fetches
@pytest.mark.parametrize("isolation", [None, IsolationLevel.REPEATABLE_READ])
@pytest.mark.parametrize("commits", [False, True])
async def test_a_transaction_of_the_application(
    conninfo: str, store: DocumentStore, stream: UUID, fetch: Fetch, isolation: IsolationLevel | None, *, commits: bool
) -> None:
    """Neither a fetch nor a save ends it."""
    note = Note()
    async with store.query_session() as session:
        assert await session.query(Note).count() == 0
    async with await psycopg.AsyncConnection.connect(conninfo) as connection:
        await connection.set_isolation_level(isolation)
        await connection.execute("create temporary table mine () on commit drop")
        async with store.lightweight_session(options=SessionOptions(connection=connection)) as session:
            found = await fetch(session, stream)
            assert (found.current_version, found.aggregate) == (3, Counts(id=stream, a=1, b=1, c=1))
            session.store(note)
            found.append(C())
            await session.save_changes()
        # It would be gone if the transaction had ended.
        await connection.execute("select from mine")
        await (connection.commit() if commits else connection.rollback())
    async with store.query_session() as session:
        assert (await session.load(Note, note.id) is not None) == commits
        assert len(await session.events.fetch_stream(stream)) == (4 if commits else 3)


@pytest.mark.baseline(f"{FETCH}.the_exclusive_fetch_still_holds_its_stream_lock")
@pytest.mark.parametrize("fetch", [exclusively, batched(exclusively)], ids=["alone", "batched"])
async def test_an_exclusive_fetch_holds_its_lock(
    conninfo: str, store: DocumentStore, stream: UUID, fetch: Fetch
) -> None:
    async with store.lightweight_session() as session:
        held = await fetch(session, stream)
        async with await psycopg.AsyncConnection.connect(conninfo) as other:
            query = psycopg.sql.SQL("select from {} where id = %s for update nowait").format(
                psycopg.sql.Identifier(store.options.schema, "mt_streams")
            )
            with pytest.raises(psycopg.errors.LockNotAvailable):
                await other.execute(query, (stream,))
            await other.rollback()
            held.append(C())
            await session.save_changes()
            await other.execute(query, (stream,))
    async with store.lightweight_session() as session:
        assert (await fetch(session, stream)).current_version == 4
