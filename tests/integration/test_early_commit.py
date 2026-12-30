"""The end of a transaction is sent together with the last statements of a save, but only where that is safe."""

import asyncio
from collections.abc import AsyncIterator
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import AsyncConnection, sql
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    Concurrency,
    DocumentAlreadyExistsError,
    DocumentStore,
    DocumentVersionError,
    Event,
    ForeignKey,
    NewEvent,
    SessionOptions,
    SnapshotLifecycle,
    StoreOptions,
    StreamVersionError,
    TagConcurrencyError,
    TagQuery,
)
from pymarten.pipelines import send_together
from pymarten.statements import WatchedConnection
from tests.database import MartenDatabases

SUITE = "EventSourcingTests.commit_travels_with_the_writes"


class Noted(BaseModel):
    text: str


class Notes(BaseModel):
    """What a decision is based on, without an id of its own for a boundary."""

    id: UUID | None = None
    count: int = 0

    @classmethod
    def evolve(cls, notes: Notes | None, _: Noted) -> Notes:
        return cls(id=notes.id if notes else None, count=notes.count + 1 if notes else 1)


class Plain(BaseModel):
    id: UUID
    name: str = ""


class Revised(BaseModel):
    id: UUID
    name: str = ""
    version: int = 0


class Guarded(BaseModel):
    id: UUID
    name: str = ""
    version: UUID | None = None


class Child(BaseModel):
    id: UUID
    parent: UUID


class Room(RootModel[str], frozen=True):
    pass


class Desk(RootModel[str], frozen=True):
    pass


@pytest.fixture
def commits(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """How each transaction that wrote something has ended."""
    seen: list[str] = []
    commit = WatchedConnection.commit

    async def separate(self: WatchedConnection) -> None:
        if self.info.transaction_status is not psycopg.pq.TransactionStatus.IDLE:
            seen.append("separate")
        await commit(self)

    async def together(*args: Any, commit: bool = False) -> Any:  # noqa: ANN401
        result = await send_together(*args, commit=commit)
        if commit:
            seen.append("together" if result[1] is None else "failed")
        return result

    monkeypatch.setattr(WatchedConnection, "commit", separate)
    for module in ("pymarten.documents.changes", "pymarten.events.operations"):
        monkeypatch.setattr(f"{module}.send_together", together)
    return seen


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[DocumentStore]:
    options = StoreOptions(schema=f"early_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.documents.register(Plain)
        store.documents.register(Revised, concurrency=Concurrency.REVISIONS)
        store.documents.register(Guarded, concurrency=Concurrency.OPTIMISTIC)
        store.documents.register(Child, foreign_keys=[ForeignKey("parent", Plain)])
        store.events.register(Noted)
        store.events.register_tag(Room, "room")
        store.events.register_tag(Desk, "desk")
        yield store


async def warm(store: DocumentStore, commits: list[str]) -> None:
    """Do what only happens the first time."""
    async with store.lightweight_session() as session:
        parent = Plain(id=uuid4())
        session.store(parent, Revised(id=uuid4()), Guarded(id=uuid4()), Child(id=uuid4(), parent=parent.id))
        session.events.append(uuid4(), NewEvent(Noted(text="first"), tags=[Room("first"), Desk("first")]))
        await session.save_changes()
    commits.clear()


async def test_documents(store: DocumentStore, commits: list[str]) -> None:
    await warm(store, commits)
    plain, others = Plain(id=uuid4(), name="a"), [Plain(id=uuid4()) for _ in range(3)]
    revised = [Revised(id=uuid4()) for _ in range(3)]
    async with store.lightweight_session() as session:
        session.store(Child(id=(child := uuid4()), parent=plain.id), plain, *others, *revised)
        await session.save_changes()
        assert [each.version for each in revised] == [1, 1, 1]
        session.delete(Child, child)
        session.delete(others[0])
        await session.save_changes()
    assert commits == ["together", "together"]
    async with store.query_session() as reader:
        assert await reader.load(Plain, plain.id) == plain
        assert await reader.load(Plain, others[0].id) is None
        assert await reader.load(Child, child) is None
        assert await reader.load(Revised, revised[2].id) == revised[2]


async def test_documents_that_the_database_refuses(store: DocumentStore, commits: list[str]) -> None:
    await warm(store, commits)
    plain = Plain(id=uuid4())
    async with store.lightweight_session() as session:
        session.store(plain, Child(id=uuid4(), parent=uuid4()))
        with pytest.raises(psycopg.errors.ForeignKeyViolation):
            await session.save_changes()
    assert commits == ["failed"]
    async with store.query_session() as reader:
        assert await reader.load(Plain, plain.id) is None


@pytest.mark.baseline(f"{SUITE}.a_document_insert_keeps_its_own_commit")
async def test_documents_that_we_can_refuse(store: DocumentStore, commits: list[str]) -> None:
    await warm(store, commits)
    plain, guarded, revised = Plain(id=uuid4()), Guarded(id=uuid4()), Revised(id=uuid4())
    async with store.lightweight_session() as session:
        session.insert(plain)
        await session.save_changes()
        session.store(guarded)
        await session.save_changes()
        session.store(revised)
        await session.save_changes()
        assert commits == ["separate", "separate", "together"]
        session.insert(plain)
        with pytest.raises(DocumentAlreadyExistsError):
            await session.save_changes()
        session.eject_all_pending_changes()
        session.store(Guarded(id=guarded.id, name="lost", version=uuid4()))
        with pytest.raises(DocumentVersionError):
            await session.save_changes()
        session.eject_all_pending_changes()
        session.update_revision(Revised(id=revised.id, name="lost"), 1)
        with pytest.raises(DocumentVersionError):
            await session.save_changes()
    async with store.query_session() as reader:
        assert await reader.load(Guarded, guarded.id) == guarded
        assert await reader.load(Revised, revised.id) == revised
    assert commits == ["separate", "separate", "together"]


@pytest.mark.baseline(f"{SUITE}.a_lost_stream_version_saves_nothing")
async def test_a_stream_that_has_moved_on(store: DocumentStore, commits: list[str]) -> None:
    await warm(store, commits)
    stream, plain = uuid4(), Plain(id=uuid4())
    async with store.lightweight_session() as session:
        session.events.append(stream, Noted(text="a"))
        await session.save_changes()
        fetched = await session.events.fetch_for_writing(Notes, stream)
        async with store.lightweight_session() as other:
            other.events.append(stream, Noted(text="b"))
            await other.save_changes()
        session.store(plain)
        fetched.append(Noted(text="lost"))
        with pytest.raises(StreamVersionError):
            await session.save_changes()
    assert commits == ["together", "together", "failed"]
    async with store.query_session() as reader:
        assert len(await reader.events.fetch_stream(stream)) == 2
        assert await reader.load(Plain, plain.id) is None


@pytest.mark.baseline(
    f"{SUITE}.a_dcb_boundary", f"{SUITE}.a_lost_dcb_boundary_saves_nothing_and_names_every_tag_that_moved"
)
@pytest.mark.parametrize("known", [False, True])
async def test_a_boundary_that_has_moved(store: DocumentStore, commits: list[str], *, known: bool) -> None:
    await warm(store, commits)
    room, desk = Room(uuid4().hex), Desk(uuid4().hex)
    query = TagQuery(room, desk)

    async def append(*tags: Room | Desk) -> None:
        async with store.lightweight_session() as other:
            other.events.append(uuid4(), NewEvent(Noted(text="other"), tags=list(tags)))
            await other.save_changes()

    if known:
        await append(room)
        await append(desk)
    async with store.lightweight_session() as session:
        boundary = await session.events.fetch_for_writing_by_tags(Notes, query)
        await append(room)
        await append(desk)
        commits.clear()
        boundary.append(NewEvent(Noted(text="lost"), tags=[room]))
        with pytest.raises(TagConcurrencyError) as caught:
            await session.save_changes()
    assert commits == ["failed"]
    assert set(caught.value.conflicting_tags) == {room, desk}
    assert caught.value.conflicting_sequence is not None
    async with store.query_session() as reader:
        events = await reader.events.query_by_tags(query)
    assert {event.data.text for event in events} == {"other"}


@pytest.mark.baseline(f"{SUITE}.a_commit_that_fails_on_a_deferred_constraint_saves_nothing")
async def test_a_commit_that_fails(store: DocumentStore, commits: list[str]) -> None:
    await warm(store, commits)
    table = sql.Identifier(store.options.schema, "mt_doc_child")
    async with store._pool.connection() as connection:
        found = await connection.execute(
            "select conname from pg_constraint where conrelid = %s::regclass and contype = 'f'",
            (f"{store.options.schema}.mt_doc_child",),
        )
        [[name]] = await found.fetchall()
        change = sql.SQL("alter table {} alter constraint {} deferrable initially deferred")
        await connection.execute(change.format(table, sql.Identifier(name)))
    commits.clear()
    child = Child(id=uuid4(), parent=uuid4())
    async with store.lightweight_session() as session:
        session.store(child)
        with pytest.raises(psycopg.errors.ForeignKeyViolation):
            await session.save_changes()
        assert commits == ["failed"]
        session.eject_all_pending_changes()
        session.store(Plain(id=child.parent))
        await session.save_changes()
        assert await session.load(Child, child.id) is None


@pytest.mark.baseline(
    f"{SUITE}.a_transaction_participant_keeps_its_own_commit",
    f"{SUITE}.a_transaction_of_the_callers_is_not_committed",
    f"{SUITE}.queued_sql_ahead_of_an_answer_keeps_its_own_commit",
)
async def test_what_others_do_in_the_transaction(store: DocumentStore, commits: list[str]) -> None:
    await warm(store, commits)
    plain, stream = Plain(id=uuid4()), uuid4()
    calls: list[int] = []

    async def take_part(connection: AsyncConnection[Any]) -> None:
        calls.append(connection.info.backend_pid)

    async with store.lightweight_session() as session:
        session.events.append(stream, Noted(text="a"))
        session.add_transaction_participant(take_part)
        await session.save_changes()
        session.add_transaction_participant(take_part)
        await session.save_changes()
        assert len(calls) == 2
        assert "together" not in commits
        session.queue_sql(t"select {1}")
        session.store(plain)
        await session.save_changes()
    assert "together" not in commits
    async with await AsyncConnection.connect(store._conninfo) as connection:
        await connection.execute("select 1")
        async with store.lightweight_session(options=SessionOptions(connection=connection)) as session:
            session.delete(plain)
            session.events.append(stream, Noted(text="b"))
            await session.save_changes()
        await connection.rollback()
    assert "together" not in commits
    async with store.query_session() as reader:
        assert await reader.load(Plain, plain.id) == plain
        assert len(await reader.events.fetch_stream(stream)) == 1


@pytest.mark.baseline(f"{SUITE}.cancelling_a_save_that_waits_on_a_lock_saves_nothing")
async def test_a_save_that_is_cancelled(store: DocumentStore, commits: list[str]) -> None:
    await warm(store, commits)
    stream = uuid4()
    async with store.lightweight_session() as session:
        session.events.append(stream, Noted(text="a"))
        await session.save_changes()

    async def append() -> None:
        async with store.lightweight_session() as session:
            session.events.append(stream, Noted(text="b"))
            await session.save_changes()

    async with await AsyncConnection.connect(store._conninfo) as blocker:
        table = sql.Identifier(store.options.schema, "mt_streams")
        await blocker.execute(sql.SQL("select from {} where id = %s for update").format(table), (stream,))
        task = asyncio.create_task(append())
        await asyncio.sleep(0.3)
        assert not task.done()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    async with store.query_session() as reader:
        assert len(await reader.events.fetch_stream(stream)) == 1
    await append()
    async with store.query_session() as reader:
        assert len(await reader.events.fetch_stream(stream)) == 2


@pytest.mark.baseline(f"{SUITE}.an_append_with_an_inline_snapshot")
async def test_an_inline_snapshot(marten_databases: MartenDatabases, commits: list[str]) -> None:
    class Tally(BaseModel):
        id: UUID
        count: int = 0
        version: int = 0

        @classmethod
        def evolve(cls, tally: Tally | None, event: Event[Noted]) -> Tally:
            return cls(id=event.stream_id, count=tally.count + 1 if tally else 1)

    options = StoreOptions(schema=f"early_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(marten_databases.empty(), options) as store:
        store.projections.snapshot(Tally, SnapshotLifecycle.INLINE)
        stream = uuid4()
        for expected in range(1, 4):
            async with store.lightweight_session() as session:
                session.events.append(stream, Noted(text="a"))
                await session.save_changes()
                tally = await session.load(Tally, stream)
            assert tally is not None
            assert (tally.count, tally.version) == (expected, expected)
        assert commits[-1] == "together"


@pytest.mark.baseline(f"{SUITE}.the_save_runs_at_read_committed_whatever_the_database_defaults_to")
async def test_the_isolation_does_not_depend_on_the_database(marten_databases: MartenDatabases) -> None:
    conninfo = marten_databases.new(None)
    async with await AsyncConnection.connect(conninfo, autocommit=True) as connection:
        name = sql.Identifier(connection.info.dbname)
        await connection.execute(
            sql.SQL("alter database {} set default_transaction_isolation = 'repeatable read'").format(name)
        )
    options = StoreOptions(schema=f"early_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(conninfo, options) as store:
        store.events.register(Noted)
        stream = uuid4()

        async def append() -> None:
            async with store.lightweight_session() as session:
                session.events.append(stream, Noted(text="a"))
                await session.save_changes()

        await append()
        await asyncio.gather(*(append() for _ in range(20)))
        async with store.query_session() as reader:
            assert len(await reader.events.fetch_stream(stream)) == 21
