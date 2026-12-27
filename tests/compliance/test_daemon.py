"""Ports the parts of the daemon suites that PyMarten supports: ``AsyncDaemonCompliance``,
``RebuildAndCatchUpCompliance`` and the async half of ``MultiStreamProjectionCompliance``.
"""

import asyncio
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import AsyncExitStack
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg.rows import scalar_row
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DaemonMode,
    DaemonOptions,
    DocumentSession,
    DocumentStore,
    Event,
    EventGrouping,
    EventProjection,
    MultiStreamProjection,
    ParkedOutcome,
    ProjectionLifecycle,
    ProjectionsBehindError,
    QuerySession,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    TenancyStyle,
    applies,
    projects,
)
from pymarten.events.daemon import lock_id_for
from tests.database import MartenDatabases

DAEMON = "AsyncDaemonCompliance"
REBUILD = "RebuildAndCatchUpCompliance"
MULTI = "MultiStreamProjectionCompliance"
INLINE, ASYNC = ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC
SOON = timedelta(seconds=15)
QUICK = DaemonOptions(
    batch_size=3,  # so that every test needs several
    fast_polling=timedelta(milliseconds=10),
    slow_polling=timedelta(milliseconds=50),
    stale_gap_after=timedelta(milliseconds=300),
)
HOT_COLD = DaemonOptions(
    mode=DaemonMode.HOT_COLD, batch_size=3, fast_polling=QUICK.fast_polling, slow_polling=QUICK.slow_polling
)


def ports(suite: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"{suite}.{name}" for name in names))


class ItemAdded(BaseModel):
    name: str


class ItemRemoved(BaseModel):
    name: str


class Tally(BaseModel):
    id: UUID
    version: int = 0
    added: int = 0
    removed: int = 0

    @applies
    def on_added(self, _: ItemAdded) -> None:
        self.added += 1

    @applies
    def on_removed(self, _: ItemRemoved) -> None:
        self.removed += 1


class Item(BaseModel):
    id: str
    version: int = 0
    history: list[str] = []


class Items(MultiStreamProjection[Item]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(ItemAdded, lambda event: event.name)
        self.identity(ItemRemoved, lambda event: event.name)

    @applies
    def on_added(self, event: Event[ItemAdded], item: Item) -> None:
        item.history.append(f"+{event.sequence}")

    @applies
    def on_removed(self, event: Event[ItemRemoved], item: Item) -> None:
        item.history.append(f"-{event.sequence}")


class Entry(BaseModel):
    id: UUID
    name: str


class Journal(EventProjection):
    @projects
    def added(self, event: Event[ItemAdded]) -> Entry:
        return Entry(id=event.id, name=event.data.name)


class Database:
    def __init__(self, conninfo: str) -> None:
        self.conninfo = conninfo

    def fetch(self, query: str, *values: object) -> list[Any]:
        with psycopg.connect(self.conninfo, autocommit=True, row_factory=scalar_row) as connection:
            return connection.execute(query.encode(), values).fetchall()

    def run(self, query: str, *values: object) -> None:
        with psycopg.connect(self.conninfo, autocommit=True) as connection:
            connection.execute(query.encode(), values)


@pytest.fixture
def database(marten_databases: MartenDatabases) -> Database:
    """One of its own, because the daemon follows all transactions in it."""
    return Database(marten_databases.new(StoreOptions()))


type OpenStore = Callable[..., Any]


@pytest.fixture
async def open_store(database: Database) -> AsyncIterator[OpenStore]:
    async with AsyncExitStack[Any]() as stack:

        async def open_one(lifecycle: ProjectionLifecycle = ASYNC, *more: Any) -> DocumentStore:  # noqa: ANN401
            store = DocumentStore(database.conninfo, StoreOptions(auto_create=AutoCreate.CREATE_ONLY))
            store.projections.snapshot(Tally, SnapshotLifecycle[lifecycle.name])
            for projection in (Items(), Journal(), *more):
                store.projections.add(projection, lifecycle)
            return await stack.enter_async_context(store)

        yield open_one


@pytest.fixture
async def store(open_store: OpenStore) -> DocumentStore:
    opened: DocumentStore = await open_store()
    return opened


async def append(store: DocumentStore, *events: BaseModel, stream: UUID | None = None) -> UUID:
    stream = stream or uuid4()
    async with store.lightweight_session() as session:
        session.events.append(stream, *events)
        await session.save_changes()
    return stream


async def load[T: BaseModel](store: DocumentStore, model: type[T], document_id: UUID | str) -> T | None:
    async with store.query_session() as session:
        return await session.load(model, document_id)


async def count(store: DocumentStore, model: type[BaseModel]) -> int:
    async with store.query_session() as session:
        return await session.query(model).count()


def added(*names: str) -> list[ItemAdded]:
    return [ItemAdded(name=name) for name in names]


@ports(DAEMON, "async_projection_catches_up_and_persists_the_document")
@ports(MULTI, "the_async_lifecycle_produces_the_same_aggregate_as_inline")
async def test_running_in_the_background(store: DocumentStore) -> None:
    before = await append(store, *added("a", "b"), ItemRemoved(name="a"), *added("a", "c"))
    assert await load(store, Tally, before) is None
    async with store.projection_daemon(QUICK) as daemon:
        await store.wait_for_non_stale_projection_data(SOON)
        assert await load(store, Tally, before) == Tally(id=before, version=5, added=4, removed=1)
        while_running = await append(store, *added("a", "a"))
        await append(store, *added("b"), stream=before)
        await store.wait_for_non_stale_projection_data(SOON)
        assert daemon.running == ["Tally", "Item", "Journal"]
        assert daemon.failures == {}

    assert await load(store, Tally, before) == Tally(id=before, version=6, added=5, removed=1)
    assert await load(store, Tally, while_running) == Tally(id=while_running, version=2, added=2)
    assert await load(store, Item, "a") == Item(id="a", version=7, history=["+1", "-3", "+4", "+6", "+7"])
    assert await count(store, Entry) == 7

    # It resumes where it stopped.
    await append(store, *added("a"))
    async with store.projection_daemon(QUICK):
        await store.wait_for_non_stale_projection_data(SOON)
    assert await count(store, Entry) == 8


@ports(REBUILD, "catch_up_advances_the_projection_without_a_full_daemon_run")
@ports(REBUILD, "catch_up_is_safe_to_call_when_there_is_nothing_to_do")
async def test_catching_up(store: DocumentStore) -> None:
    daemon = store.projection_daemon(QUICK)
    await daemon.catch_up()
    stream = await append(store, *added("a", "b", "c", "d"))
    for _ in range(2):
        await daemon.catch_up()
        assert await load(store, Tally, stream) == Tally(id=stream, version=4, added=4)
    progress = {row.name: row.sequence for row in await store.projection_progress()}
    assert progress == dict.fromkeys(
        ("HighWaterMark", "HighWaterAllocationFence", "Tally:All", "Item:All", "Journal:All"), 4
    )


@ports("ExtendedProgressionCompliance", "a_first_commit_still_fails_on_a_row_another_daemon_committed")
async def test_many_daemons_apply_each_event_once(store: DocumentStore, open_store: OpenStore) -> None:
    """Even in `SOLO` mode, where nothing tells them of each other."""
    stores = [store, *[await open_store() for _ in range(2)]]
    async with AsyncExitStack[Any]() as stack:
        for each in stores:
            await stack.enter_async_context(each.projection_daemon(QUICK))
        await asyncio.gather(*(append(stores[i % 3], *added("a", "b")) for i in range(40)))
        await store.wait_for_non_stale_projection_data(SOON)
    item = await load(store, Item, "a")
    assert item is not None
    assert len(item.history) == len(set(item.history)) == 40
    assert item.history == sorted(item.history, key=int)
    assert await count(store, Tally) == 40


async def test_another_process_takes_over(store: DocumentStore, open_store: OpenStore) -> None:
    second = await open_store()
    first_daemon, second_daemon = store.projection_daemon(HOT_COLD), second.projection_daemon(HOT_COLD)
    await first_daemon.start()
    await until(lambda: len(first_daemon.running) == 3)
    async with second_daemon:
        await append(store, *added("a"))
        await store.wait_for_non_stale_projection_data(SOON)
        assert second_daemon.running == []
        await first_daemon.stop()
        await until(lambda: len(second_daemon.running) == 3)
        await append(store, *added("a"))
        await store.wait_for_non_stale_projection_data(SOON)
    assert await load(store, Item, "a") == Item(id="a", version=2, history=["+1", "+2"])


async def test_a_lost_connection(store: DocumentStore, database: Database) -> None:
    async with store.projection_daemon(HOT_COLD) as daemon:
        await until(lambda: len(daemon.running) == 3)
        holders = "select pid from pg_locks where locktype = 'advisory' and objid = %s"
        lock_id = lock_id_for("public", "Item:All", 4444)
        [holder] = database.fetch(holders, lock_id)
        database.run("select pg_terminate_backend(%s)", holder)
        await append(store, *added("a"))
        await store.wait_for_non_stale_projection_data(SOON)
        assert database.fetch(holders, lock_id) not in ([], [holder])


async def until(condition: Callable[[], bool]) -> None:
    async with asyncio.timeout(SOON.total_seconds()):
        while not condition():  # noqa: ASYNC110
            await asyncio.sleep(0.01)


@ports(
    "AsyncFetchLatestCompliance",
    "fetch_latest_an_async_aggregate_the_daemon_has_caught_up",
    "fetch_latest_an_async_aggregate_the_daemon_has_not_caught_up",
    "project_latest_on_an_async_aggregate_the_daemon_has_not_caught_up",
)
async def test_fetching_an_aggregate_that_the_daemon_maintains(store: DocumentStore) -> None:
    stream = await append(store, *added("a", "b"))
    await store.projection_daemon(QUICK).catch_up()
    for behind in range(3):
        expected = Tally(id=stream, version=2 + behind, added=2 + behind)
        async with store.lightweight_session() as session:
            assert await session.events.fetch_latest(Tally, stream) == expected
            assert (await session.events.fetch_for_writing(Tally, stream)).aggregate == expected
            session.events.append(stream, *added("c"))
            projected = await session.events.project_latest(Tally, stream)
            assert projected is not None
            assert projected.added == 3 + behind
            await session.save_changes()
        assert await load(store, Tally, stream) == Tally(id=stream, version=2, added=2)


# The high water mark


@ports(DAEMON, "an_in_flight_append_below_committed_events_is_not_stepped_over")
async def test_an_append_in_flight_is_waited_for(store: DocumentStore) -> None:
    late = uuid4()
    async with store.projection_daemon(QUICK), store.lightweight_session() as slow:
        await append(store, *added("a"))
        await store.wait_for_non_stale_projection_data(SOON)
        slow.events.append(late, *added("late"))
        await slow._connection.begin()
        async with slow._connection() as connection:
            await slow.events.flush(connection, [])
            await append(store, *added("b"))
            with pytest.raises(ProjectionsBehindError, match="Item:All at 1"):
                await store.wait_for_non_stale_projection_data(timedelta(seconds=1.5))
        await slow._connection.commit()
        await store.wait_for_non_stale_projection_data(SOON)
    assert await load(store, Tally, late) == Tally(id=late, version=1, added=1)


async def test_a_dead_gap_is_skipped_and_recorded(store: DocumentStore, database: Database) -> None:
    """Neither a session that did nothing since the gap appeared, nor one in another database, holds it up."""
    await append(store, *added("a"))
    async with store.projection_daemon(QUICK):
        await store.wait_for_non_stale_projection_data(SOON)
        with psycopg.connect(database.conninfo) as idle:
            idle.execute("select 1")
            fence = "select last_updated > %s from mt_event_progression where name = 'HighWaterAllocationFence'"
            now = datetime.now(UTC)
            await until(lambda: database.fetch(fence, now) == [True])
            database.run("select nextval('mt_events_sequence') from generate_series(1, 3)")
            await append(store, *added("b"))
            await store.wait_for_non_stale_projection_data(SOON)
    assert await load(store, Item, "b") == Item(id="b", version=5, history=["+5"])
    [skip] = database.fetch("select to_jsonb(s) from mt_high_water_skips s")
    assert (skip["starting_sequence"], skip["reason"], skip["gaps"]) == (1, "Proven", [2, 4])
    assert skip["ending_sequence"] in (4, 5)  # The gap can be noticed before or after the event that follows it.


@pytest.mark.parametrize("how", ["idle", "wrote", "prepared"])
async def test_a_transaction_that_could_fill_the_gap_is_waited_for(
    store: DocumentStore, database: Database, how: str
) -> None:
    await append(store, *added("a"))
    async with store.projection_daemon(QUICK):
        await store.wait_for_non_stale_projection_data(SOON)
        with psycopg.connect(database.conninfo) as other:
            other.execute("select nextval('mt_events_sequence')")
            if how != "idle":
                other.execute("create table unrelated ()")
            if how == "prepared":
                other.execute("prepare transaction 'gap'")
            await append(store, *added("b"))
            with pytest.raises(ProjectionsBehindError):
                await store.wait_for_non_stale_projection_data(timedelta(seconds=1))
            if how == "prepared":
                database.run("rollback prepared 'gap'")
            other.rollback()
        await store.wait_for_non_stale_projection_data(SOON)


async def test_a_transaction_that_is_prepared_once_the_gap_is_known(store: DocumentStore, database: Database) -> None:
    """It has no session any more, and wrote nothing until after the gap was noticed."""
    await append(store, *added("a"))
    daemon = store.projection_daemon(QUICK)
    await daemon.catch_up()

    async def detect() -> int:
        async with daemon._watching() as watcher:
            return await daemon._high_water.detect(watcher)

    with psycopg.connect(database.conninfo) as other:
        other.execute("select nextval('mt_events_sequence')")
        assert await detect() == 1
        other.execute("create table unrelated ()")
        other.execute("prepare transaction 'gap'")
    await asyncio.sleep(QUICK.stale_gap_after.total_seconds())
    assert await detect() == 1
    database.run("rollback prepared 'gap'")
    assert await detect() == 2


@ports(
    DAEMON,
    "all_projection_progress_carries_each_rows_last_updated",
    "the_high_water_rows_last_updated_moves_on_an_idle_daemon",
)
async def test_progress_shows_that_the_daemon_is_alive(store: DocumentStore) -> None:
    async def updated() -> datetime:
        progress = {row.name: row.last_updated for row in await store.projection_progress()}
        assert all(moment and abs(datetime.now(UTC) - moment) < timedelta(minutes=5) for moment in progress.values())
        moment = progress["HighWaterMark"]
        assert moment is not None
        return moment

    await append(store, *added("a"))
    async with store.projection_daemon(QUICK):
        await store.wait_for_non_stale_projection_data(SOON)
        first = await updated()
        async with asyncio.timeout(SOON.total_seconds()):
            while await updated() == first:  # noqa: ASYNC110
                await asyncio.sleep(0.05)


# Rebuilding


@ports(DAEMON, "rebuild_the_projection_from_the_event_stream")
@ports(
    REBUILD,
    "a_rebuild_reproduces_the_projected_state",
    "a_rebuild_removes_state_the_replay_cannot_produce",
    "rebuilding_twice_is_idempotent",
    "a_rebuild_picks_up_events_appended_after_the_first_catch_up",
    "rebuilding_one_projection_leaves_another_alone",
    "rebuilding_by_projection_name_agrees_with_rebuilding_by_view_type",
    "a_rebuild_reproduces_every_stream_not_just_the_last",
)
@ports(MULTI, "a_rebuild_reproduces_the_grouping")
@pytest.mark.parametrize("lifecycle", [INLINE, ASYNC], ids=["inline", "async"])
async def test_rebuilding(open_store: OpenStore, database: Database, lifecycle: ProjectionLifecycle) -> None:
    store: DocumentStore = await open_store(lifecycle)
    streams = [await append(store, *added("a", "b")) for _ in range(3)]
    daemon = store.projection_daemon(QUICK)
    await daemon.catch_up()
    await append(store, ItemRemoved(name="a"), stream=streams[0])
    async with store.lightweight_session() as session:
        session.store(Tally(id=uuid4(), added=99), Item(id="stray"), Entry(id=uuid4(), name="stray"))
        await session.save_changes()
    database.run("""update mt_doc_tally set data = data || '{"Added": 50}'""")

    for projection in (Tally, "Tally"):
        await daemon.rebuild(projection)
        for stream in streams:
            removed = int(stream == streams[0])
            assert await load(store, Tally, stream) == Tally(id=stream, version=2 + removed, added=2, removed=removed)
        assert await count(store, Tally) == 3
        assert await count(store, Item) == 3
    await daemon.rebuild(Items)
    await daemon.rebuild(Journal)
    assert await count(store, Item) == 2
    assert await count(store, Entry) == 6

    # Everything goes on from there, without repeating anything.
    await append(store, *added("a"), stream=streams[0])
    await daemon.catch_up()
    item = await load(store, Item, "a")
    assert item is not None
    assert item.history == ["+1", "+3", "+5", "-7", "+8"]
    assert await count(store, Entry) == 7


@ports(REBUILD, "rebuilding_a_projection_with_no_events_is_not_an_error")
async def test_rebuilding_without_events(store: DocumentStore) -> None:
    daemon = store.projection_daemon(QUICK)
    await daemon.rebuild(Tally)
    assert await count(store, Tally) == 0
    with pytest.raises(ConfigurationError, match="no inline or async projection"):
        await daemon.rebuild("Unknown")


@pytest.mark.parametrize("lifecycle", [INLINE, ASYNC], ids=["inline", "async"])
async def test_rebuilding_during_appends(open_store: OpenStore, lifecycle: ProjectionLifecycle) -> None:
    store: DocumentStore = await open_store(lifecycle)
    stream = await append(store, *added("a"))
    async with store.projection_daemon(QUICK) as daemon:

        async def write() -> None:
            for _ in range(10):
                await append(store, *added("a"), stream=stream)

        async def rebuild() -> None:
            for projection in (Tally, Items, Journal, Tally, Items):
                await daemon.rebuild(projection)

        await asyncio.gather(write(), write(), rebuild())
        await store.wait_for_non_stale_projection_data(SOON)
    assert await load(store, Tally, stream) == Tally(id=stream, version=21, added=21)
    item = await load(store, Item, "a")
    assert item is not None
    assert item.history == [f"+{i}" for i in range(1, 22)]
    assert await count(store, Entry) == 21


async def test_rebuilding_an_inline_projection_waits_for_a_save(open_store: OpenStore) -> None:
    reached, go_on = asyncio.Event(), asyncio.Event()

    class Slow(EventProjection):
        @projects
        async def removed(self, _: ItemRemoved) -> None:
            reached.set()
            await go_on.wait()

    store: DocumentStore = await open_store(INLINE, Slow())
    await append(store, *added("a"))
    async with asyncio.timeout(SOON.total_seconds()), asyncio.TaskGroup() as tasks:
        tasks.create_task(append(store, ItemRemoved(name="a")))
        await reached.wait()
        rebuild = tasks.create_task(store.projection_daemon(QUICK).rebuild(Items))
        await asyncio.sleep(0.3)
        assert not rebuild.done()
        go_on.set()
    item = await load(store, Item, "a")
    assert item is not None
    assert item.history == ["+1", "-2"]


@ports(
    MULTI,
    "the_events_of_one_save_fold_in_order_inline_and_on_a_rebuild",
    "an_event_a_custom_grouping_made_up_folds_first_inline_and_on_a_rebuild",
)
async def test_a_custom_grouping_is_rebuilt_alike(open_store: OpenStore) -> None:
    class Summary(BaseModel):
        id: str
        version: int = 0
        names: list[str] = []

    class Summaries(MultiStreamProjection[Summary]):
        def __init__(self) -> None:
            super().__init__()
            self.custom_grouping(self.everything)

        async def everything(self, _: QuerySession, events: Sequence[Event[Any]], grouping: EventGrouping) -> None:
            grouping.add_events("all", events)
            grouping.add_event("all", ItemAdded(name="made up"))

        @applies
        def on_added(self, event: ItemAdded, summary: Summary) -> None:
            summary.names.append(event.name)

    store: DocumentStore = await open_store(INLINE, Summaries())
    await append(store, *added("c", "a", "b"))
    inline = await load(store, Summary, "all")
    assert inline is not None
    assert inline.names == ["made up", "c", "a", "b"]
    await store.projection_daemon().rebuild(Summary)
    rebuilt = await load(store, Summary, "all")
    assert rebuilt is not None
    assert rebuilt.names == inline.names


# Failures


class Fragile(BaseModel):
    id: UUID
    version: int = 0
    names: list[str] = []


class FragileProjection(SingleStreamProjection[Fragile]):
    broken = True

    @applies
    def on_added(self, event: ItemAdded, fragile: Fragile) -> None:
        if event.name == "poison" and self.broken:
            raise ValueError("poison")
        fragile.names.append(event.name)


async def test_a_failing_projection_stops_alone_and_recovers(open_store: OpenStore) -> None:
    projection = FragileProjection()
    store: DocumentStore = await open_store(ASYNC, projection)
    stream = await append(store, *added("a", "b", "c", "d", "poison", "e"))
    options = replace(QUICK, park_failures=False)
    async with store.projection_daemon(options) as daemon:
        await until(lambda: "Fragile" in daemon.failures)
        with pytest.raises(ProjectionsBehindError) as behind:
            await store.wait_for_non_stale_projection_data(timedelta(seconds=0.5))
        assert behind.value.behind == {"Fragile:All": 3}  # whole batches only
        assert await count(store, Entry) == 6
        with pytest.raises(ValueError, match="poison"):
            await store.projection_daemon(options).catch_up()
        with pytest.raises(ValueError, match="poison"):
            await daemon.rebuild(Fragile)
        kept = await load(store, Fragile, stream)
        assert kept is not None
        assert kept.names == ["a", "b", "c"]

        projection.broken = False
        await store.wait_for_non_stale_projection_data(SOON)
        assert daemon.failures == {}
    repaired = await load(store, Fragile, stream)
    assert repaired is not None
    assert repaired.names == ["a", "b", "c", "d", "poison", "e"]


async def test_documents_that_only_dotnet_can_park(store: DocumentStore, database: Database) -> None:
    await append(store, *added("a"))
    database.run(
        "insert into mt_parked_identities (projection_name, projection_version, shard_key, tenant_id, identity,"
        " identity_type, first_failing_seq, resume_after, failure_category)"
        " values ('Item', 1, 'All', '*DEFAULT*', 'a', 'string', 1, 0, 'ApplyEvent')",
    )
    daemon = store.projection_daemon(QUICK)
    with pytest.raises(ConfigurationError, match="parked"):
        await daemon.catch_up()
    assert (await daemon.replay_parked_identity(Items, "a")).outcome is ParkedOutcome.NOT_PARKED
    await daemon.rebuild(Items)
    await daemon.catch_up()
    assert await load(store, Item, "a") == Item(id="a", version=1, history=["+1"])


async def test_what_a_projection_cannot_do(open_store: OpenStore) -> None:
    class Greedy(EventProjection):
        @projects
        def added(self, event: ItemAdded, session: DocumentSession) -> None:
            session.events.append(uuid4(), event)

    store: DocumentStore = await open_store(ASYNC, Greedy())
    await append(store, *added("a"))
    with pytest.raises(ConfigurationError, match="cannot append events"):
        await store.projection_daemon(QUICK).catch_up()


async def test_tenants(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(tenancy=TenancyStyle.CONJOINED, auto_create=AutoCreate.CREATE_ONLY)
    async with DocumentStore(marten_databases.new(options), options) as store:
        store.projections.snapshot(Tally, SnapshotLifecycle.ASYNC)
        store.projections.add(Items(), ASYNC)
        for tenant in ("acme", "globex", "acme"):
            async with store.lightweight_session(tenant=tenant) as session:
                session.events.append(uuid4(), *added("a", "a"))
                await session.save_changes()
        daemon = store.projection_daemon(QUICK)
        await daemon.catch_up()
        for _ in range(2):
            for tenant, history in (("acme", ["+1", "+2", "+5", "+6"]), ("globex", ["+3", "+4"])):
                async with store.query_session(tenant=tenant) as session:
                    item = await session.load(Item, "a")
                    assert item is not None
                    assert item.history == history
                    assert await session.query(Tally).count() == len(history) / 2
            await daemon.rebuild(Items)
            await daemon.rebuild(Tally)


async def test_starting_and_stopping(store: DocumentStore) -> None:
    daemon = store.projection_daemon(QUICK)
    await daemon.stop()
    for _ in range(2):
        async with daemon:
            with pytest.raises(ConfigurationError, match="already"):
                await daemon.start()
            await append(store, *added("a"))
            await store.wait_for_non_stale_projection_data(SOON)
        assert daemon.running == []
