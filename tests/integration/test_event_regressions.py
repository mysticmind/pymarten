"""Cases that went wrong in .NET Marten once."""

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from json import loads
from typing import Any, override
from uuid import uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DocumentSession,
    DocumentStore,
    Event,
    MultiStreamProjection,
    ProjectionLifecycle,
    QuerySession,
    SessionListener,
    SessionOptions,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    applies,
)
from pymarten.errors import StreamAlreadyExistsError, UnknownEventTypeError
from tests.database import MartenDatabases

APPENDING = "EventSourcingTests.appending_events_regressions"
AGGREGATION = "EventSourcingTests.aggregation_projection_regressions"
MULTI = "EventSourcingTests.multi_stream_projection_regressions"
REBUILDS = "EventSourcingTests.daemon_and_rebuild_regressions"
TYPES = "EventSourcingTests.event_type_regressions"

type MakeStore = Callable[..., DocumentStore]


class Red(BaseModel):
    name: str


class Blue(BaseModel):
    name: str


class View(BaseModel):
    id: str
    names: list[str] = []

    @applies
    def red(self, event: Red) -> None:
        self.names.append(event.name)

    @applies
    def blue(self, event: Blue) -> None:
        self.names.append(event.name)


class Everything(MultiStreamProjection[View]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Red, lambda _: "all")
        self.identity(Blue, lambda _: "all")

    @applies
    def red(self, event: Red, view: View) -> None:
        view.names.append(event.name)

    @applies
    def blue(self, event: Blue, view: View) -> None:
        view.names.append(event.name)


@pytest.fixture
def make_store(marten_databases: MartenDatabases) -> MakeStore:
    conninfo = marten_databases.empty()

    def make(**settings: Any) -> DocumentStore:  # noqa: ANN401
        options = StoreOptions(
            schema=f"bugs_{uuid4().hex}",
            auto_create=AutoCreate.CREATE_OR_UPDATE,
            stream_identity=StreamIdentity.STRING,
            **settings,
        )
        return DocumentStore(conninfo, options)

    return make


@pytest.mark.baseline(f"{APPENDING}.events_a_before_save_listener_appends_are_saved_whole")
async def test_a_listener_appends(make_store: MakeStore) -> None:
    class Appending(SessionListener):
        @override
        async def before_save_changes(self, session: DocumentSession) -> None:
            session.events.append("first", Blue(name="more"))
            session.events.start_stream("second", Blue(name="new"))

    async with make_store() as store:
        store.projections.snapshot(View, SnapshotLifecycle.INLINE)
        async with store.lightweight_session(listeners=[Appending()]) as session:
            session.events.start_stream("first", Red(name="start"))
            await session.save_changes()
        async with store.query_session() as query:
            events = await query.events.fetch_stream("first")
            assert [(event.version, event.data.name) for event in events] == [(1, "start"), (2, "more")]
            assert events[0].timestamp <= events[1].timestamp
            assert await query.load(View, "first") == View(id="first", names=["start", "more"])
            assert await query.load(View, "second") == View(id="second", names=["new"])


@pytest.mark.baseline(f"{TYPES}.a_collection_among_the_events_is_refused")
async def test_a_list_is_no_event(make_store: MakeStore) -> None:
    async with make_store() as store, store.lightweight_session() as session:
        with pytest.raises(TypeError, match="must be a Pydantic model, not list"):
            session.events.append("one", Red(name="a"), [Blue(name="b")])  # type: ignore[arg-type]
        assert session.pending_streams == ()


@pytest.mark.baseline(f"{AGGREGATION}.store_a_snapshot_before_any_event_is_appended")
async def test_a_snapshot_without_events(make_store: MakeStore) -> None:
    async with make_store() as store:
        store.projections.snapshot(View, SnapshotLifecycle.INLINE)
        async with store.lightweight_session() as session:
            assert await session.load(View, "own") is None
            session.store(View(id="own", names=["x"]))
            await session.save_changes()
            session.events.start_stream("other", Red(name="a"), aggregate=View)
            await session.save_changes()
        async with store.query_session() as query:
            assert await query.load(View, "own") == View(id="own", names=["x"])
            assert await query.load(View, "other") == View(id="other", names=["a"])


@pytest.mark.baseline(f"{MULTI}.the_events_of_one_save")
async def test_events_of_one_save_keep_their_order(make_store: MakeStore) -> None:
    seen: dict[ProjectionLifecycle, Sequence[str]] = {}
    for lifecycle in (ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC):
        async with make_store() as store:
            store.projections.add(Everything(), lifecycle)
            async with store.lightweight_session() as session:
                for stream in ("one", "two"):
                    events = [Red(name="a1"), Blue(name="b1"), Red(name="a2"), Blue(name="b2"), Red(name="a3")]
                    session.events.start_stream(stream, *events)
                await session.save_changes()
            if lifecycle is ProjectionLifecycle.ASYNC:
                await store.projection_daemon().catch_up()
            async with store.query_session() as query:
                found = await query.load(View, "all")
            assert found is not None
            seen[lifecycle] = found.names
    assert seen[ProjectionLifecycle.INLINE] == ["a1", "b1", "a2", "b2", "a3"] * 2
    assert seen[ProjectionLifecycle.ASYNC] == seen[ProjectionLifecycle.INLINE]


@pytest.mark.baseline(f"{APPENDING}.losing_a_start_stream_race_throws_existing_stream_id_collision")
async def test_two_start_the_same_stream(make_store: MakeStore) -> None:
    async with make_store() as store:
        store.events.register(Red)
        await store.storage.apply_all_configured_changes_to_database()

        async def start() -> None:
            async with store.lightweight_session() as session:
                session.events.start_stream("raced", Red(name="second"))
                await session.save_changes()

        async with await psycopg.AsyncConnection.connect(store._conninfo) as connection:
            await connection.execute("select 1")  # From now on, it is in a transaction.
            async with store.lightweight_session(options=SessionOptions(connection=connection)) as first:
                first.events.start_stream("raced", Red(name="first"))
                await first.save_changes()
            second = asyncio.create_task(start())
            await asyncio.sleep(0.5)
            assert not second.done()
            await connection.commit()
            with pytest.raises(StreamAlreadyExistsError):
                await second
        async with store.query_session() as query:
            assert [event.data for event in await query.events.fetch_stream("raced")] == [Red(name="first")]


class Counter(BaseModel):
    """Counts how it was made."""

    id: str
    created: int = 0
    applied: int = 0

    @classmethod
    def create(cls, event: Event[Red]) -> Counter:
        return cls(id=str(event.stream_id), created=1)

    @applies
    def red(self, _: Red) -> None:
        self.applied += 1


@pytest.mark.baseline(
    f"{AGGREGATION}.projection_with_create_method_should_use_create_not_apply",
    f"{AGGREGATION}.projection_with_create_and_ctor_should_use_create_on_event_match",
)
@pytest.mark.parametrize("lifecycle", [SnapshotLifecycle.INLINE, SnapshotLifecycle.ASYNC])
async def test_an_event_that_creates_is_not_applied(make_store: MakeStore, lifecycle: SnapshotLifecycle) -> None:
    async with make_store() as store:
        store.projections.snapshot(Counter, lifecycle)
        async with store.lightweight_session() as session:
            session.events.append("one", Red(name="a"), Red(name="b"), Red(name="c"))
            await session.save_changes()
        if lifecycle is SnapshotLifecycle.ASYNC:
            await store.projection_daemon().catch_up()
        async with store.query_session() as query:
            assert await query.load(Counter, "one") == Counter(id="one", created=1, applied=2)


@pytest.mark.baseline(f"{TYPES}.unknown_alias_with_a_null_dotnet_type")
async def test_an_unknown_type_without_a_class(make_store: MakeStore) -> None:
    async with make_store() as store:
        async with store.lightweight_session() as session:
            session.events.append("one", Red(name="a"), Blue(name="b"))
            await session.save_changes()
        async with await psycopg.AsyncConnection.connect(store._conninfo) as connection:
            await connection.execute(
                f"update {store.options.schema}.mt_events set type = 'by_another', mt_dotnet_type = null"  # noqa: S608
                " where version = 2"
            )
        async with store.query_session() as query:
            with pytest.raises(UnknownEventTypeError) as caught:
                await query.events.fetch_stream("one")
        assert caught.value.type_name == "by_another"


class Reference(BaseModel):
    id: int = 0


class Counting(SingleStreamProjection[Counter]):
    """Reads something from the database for each event."""

    async def evolve_async(self, counter: Counter | None, name: str, session: QuerySession, _: Event[Red]) -> Counter:
        counter = counter or Counter(id=name)
        counter.applied += 1
        counter.created = await session.query(Reference).count()
        return counter


type Fetch = Callable[[DocumentSession], Awaitable[Counter | None]]

FETCHES: dict[str, Fetch] = {}


def fetching(fetch: Fetch) -> Fetch:
    FETCHES[fetch.__name__] = fetch
    return fetch


@fetching
async def latest(session: DocumentSession) -> Counter | None:
    return await session.events.fetch_latest(Counter, "one")


@fetching
async def for_writing(session: DocumentSession) -> Counter | None:
    return (await session.events.fetch_for_writing(Counter, "one")).aggregate


@fetching
async def with_version(session: DocumentSession) -> Counter | None:
    return (await session.events.fetch_for_writing(Counter, "one", expected_version=3)).aggregate


@fetching
async def exclusively(session: DocumentSession) -> Counter | None:
    return (await session.events.fetch_for_exclusive_writing(Counter, "one")).aggregate


@pytest.mark.baseline(
    "EventSourcingTests.fetch_for_writing_regressions.a_fold_that_queries_the_session_needs_one_connection"
)
@pytest.mark.parametrize("fetch", FETCHES.values(), ids=FETCHES)
@pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.LIVE, ProjectionLifecycle.ASYNC])
async def test_reading_while_folding_needs_no_other_connection(
    make_store: MakeStore, fetch: Fetch, lifecycle: ProjectionLifecycle
) -> None:
    async with make_store(pool_size=1) as store:
        store.projections.add(Counting(), lifecycle)
        async with store.lightweight_session() as session:
            session.store(Reference(id=1), Reference(id=2))
            session.events.append("one", Red(name="a"), Red(name="b"), Red(name="c"))
            await session.save_changes()
        async with asyncio.timeout(10), store.lightweight_session() as session:
            assert await fetch(session) == Counter(id="one", created=2, applied=3)


@pytest.mark.baseline(
    f"{REBUILDS}.rebuild_an_inline_snapshot_over_a_stream_that_ends_compacted",
    f"{REBUILDS}.an_async_snapshot_catches_up_over_a_stream_that_ends_compacted",
    f"{REBUILDS}.rebuild_an_async_snapshot_over_a_stream_that_ends_compacted",
)
@pytest.mark.parametrize("lifecycle", [SnapshotLifecycle.INLINE, SnapshotLifecycle.ASYNC])
async def test_a_stream_that_ends_compacted(make_store: MakeStore, lifecycle: SnapshotLifecycle) -> None:
    async with make_store() as store:
        store.projections.snapshot(View, lifecycle)
        async with store.lightweight_session() as session:
            session.events.append("one", Red(name="a"), Red(name="b"), Blue(name="c"))
            await session.save_changes()
            await session.events.compact_stream(View, "one")
            await session.save_changes()

        async def check() -> None:
            async with store.query_session() as query:
                found = await query.load(View, "one")
                assert found == View(id="one", names=["a", "b", "c"])
                metadata = await query.metadata_for(found)
            assert metadata is not None
            assert metadata.version == 3

        daemon = store.projection_daemon()
        if lifecycle is SnapshotLifecycle.ASYNC:
            await daemon.catch_up()
        await check()
        await daemon.rebuild(View)
        await check()


FETCHING = "EventSourcingTests.fetch_for_writing_regressions"


@pytest.mark.baseline(
    f"{FETCHING}.an_external_transaction_survives_a_fetch_that_follows_a_write",
    f"{FETCHING}.an_external_transaction_survives_a_fetch_that_precedes_any_write",
    f"{FETCHING}.the_batched_fetch_respects_a_caller_owned_transaction_too",
    f"{FETCHING}.fetch_latest_does_not_commit_a_caller_owned_transaction",
)
@pytest.mark.parametrize("fetch", [latest, for_writing, exclusively])
@pytest.mark.parametrize("batched", [False, True])
@pytest.mark.parametrize("writes_first", [False, True])
async def test_fetching_does_not_commit(make_store: MakeStore, fetch: Fetch, batched: bool, writes_first: bool) -> None:
    async with make_store() as store:
        store.projections.snapshot(Counter, SnapshotLifecycle.ASYNC)
        async with store.lightweight_session() as session:
            session.events.append("one", Red(name="a"), Red(name="b"), Red(name="c"))
            session.store(Reference(id=1))
            await session.save_changes()
        async with await psycopg.AsyncConnection.connect(store._conninfo) as connection:
            await connection.execute("select 1")  # From now on, it is in a transaction.
            async with store.lightweight_session(options=SessionOptions(connection=connection)) as session:
                if writes_first:
                    session.store(Reference(id=2))
                    await session.save_changes()
                if batched:
                    found, _ = await session.batch(fetch(session), session.load(Reference, 1))
                else:
                    found = await fetch(session)
                assert found == Counter(id="one", created=1, applied=2)
                session.store(Reference(id=3))
                await session.save_changes()
            await connection.rollback()
        async with store.query_session() as query:
            assert [each.id for each in await query.query(Reference).to_list()] == [1]


@pytest.mark.baseline(f"{FETCHING}.reading_back_after_an_append_does_not_double_count_the_next_fetch_for_writing")
@pytest.mark.parametrize("lifecycle", [None, SnapshotLifecycle.INLINE, SnapshotLifecycle.ASYNC])
@pytest.mark.parametrize("projected", [False, True])
@pytest.mark.parametrize("identity", [False, True])
async def test_reading_back_counts_nothing_twice(
    make_store: MakeStore, lifecycle: SnapshotLifecycle | None, projected: bool, identity: bool
) -> None:
    async with make_store() as store:
        if lifecycle is None:
            store.projections.live_stream_aggregation(Counter)
        else:
            store.projections.snapshot(Counter, lifecycle)
        store.events.cache_for_writing(Counter)
        open_session = store.identity_session if identity else store.lightweight_session
        async with open_session() as session:
            session.events.append("one", Red(name="a"))
            await session.save_changes()
        for expected in (1, 2):
            async with open_session() as session:
                stream = await session.events.fetch_for_writing(Counter, "one")
                stream.append(Red(name="b"))
                if projected:
                    after = Counter(id="one", created=1, applied=expected)
                    assert await session.events.project_latest(Counter, "one") == after
                else:
                    await session.events.fetch_latest(Counter, "one")
                await session.save_changes()
                again = await session.events.fetch_for_writing(Counter, "one")
                assert again.aggregate == Counter(id="one", created=1, applied=expected)
        async with store.lightweight_session() as session:
            again = await session.events.fetch_for_writing(Counter, "one")
            assert again.aggregate == Counter(id="one", created=1, applied=2)


LATEST_JSON = "EventSourcingTests.stream_latest_json_from_a_query_session"


@pytest.mark.baseline(
    f"{LATEST_JSON}.streams_the_latest_aggregate_by_string",
    f"{LATEST_JSON}.a_document_session_streams_the_same_json_as_a_query_session",
    f"{FETCHING}.streaming_a_latest_aggregate_shares_one_snapshot_too",
)
@pytest.mark.parametrize("lifecycle", [None, SnapshotLifecycle.INLINE, SnapshotLifecycle.ASYNC])
async def test_the_latest_state_as_json(make_store: MakeStore, lifecycle: SnapshotLifecycle | None) -> None:
    async with make_store() as store:
        if lifecycle is None:
            store.projections.live_stream_aggregation(View)
        else:
            store.projections.snapshot(View, lifecycle)
        async with store.lightweight_session() as session:
            session.events.append("one", Red(name="a"), Blue(name="b"))
            await session.save_changes()
            if lifecycle is SnapshotLifecycle.ASYNC:
                await store.projection_daemon().catch_up()
            session.events.append("one", Red(name="c"))
            await session.save_changes()
            json = await session.events.fetch_latest_json(View, "one")
        async with store.query_session() as query:
            assert await query.events.fetch_latest_json(View, "one") == json
            assert await query.events.fetch_latest_json(View, "missing") is None
        assert json is not None
        assert loads(json) == {"Id": "one", "Names": ["a", "b", "c"]}
