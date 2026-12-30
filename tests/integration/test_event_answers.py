"""What fetches, projections and the event store answer in cases that once went wrong in .NET."""

import asyncio
import logging
import re
from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    Concurrency,
    ConfigurationError,
    DaemonOptions,
    DocumentStore,
    Event,
    MultiDatabaseStore,
    NaturalKey,
    NewEvent,
    ProjectionLifecycle,
    SingleStreamProjection,
    SnapshotLifecycle,
    StaticDatabases,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    applies,
    natural_key_source,
)
from pymarten.errors import StreamAlreadyExistsError, StreamId, StreamVersionError
from pymarten.events.bulk import NewStream
from pymarten.events.operations import QueryEventStore
from pymarten.events.write_cache import AggregateKey, CachedAggregate, RecentlyUsedAggregates
from tests.database import MartenDatabases
from tests.loose import fields

EVENTS = "EventSourcingTests"
LISTENING = f"{EVENTS}.Bug_6354_listen_wakeup_is_disposed"
BULK = f"{EVENTS}.BulkEventStreamAppendTests"
PROGRESS = f"{EVENTS}.daemon_and_rebuild_regressions"
RUNTIME = f"{EVENTS}.natural_key_runtime_registration"
SAFELY = f"{EVENTS}.live_fetch_by_natural_key_reads_in_a_safe_order"
SOON = timedelta(seconds=15)
QUICK = DaemonOptions(fast_polling=timedelta(milliseconds=10), slow_polling=timedelta(milliseconds=50))


class Code(RootModel[str], frozen=True):
    pass


class Opened(BaseModel):
    code: Code


class Added(BaseModel):
    amount: int = 1


class Unrelated(BaseModel):
    name: str = ""


class Unique(BaseModel):
    id: str


class Order(BaseModel):
    id: UUID
    code: Annotated[Code | None, NaturalKey()] = None
    total: int = 0

    @natural_key_source
    @applies
    def opened(self, event: Opened) -> None:
        self.code = event.code

    @applies
    def added(self, event: Added) -> None:
        self.total += event.amount


class NamedOrder(BaseModel):
    id: str
    total: int = 0

    @applies
    def added(self, event: Added) -> None:
        self.total += event.amount


class Cache(RecentlyUsedAggregates):
    def __init__(self) -> None:
        super().__init__()
        self.hits = 0
        self.stored: list[int] = []

    def take(self, key: AggregateKey) -> CachedAggregate | None:
        found = super().take(key)
        self.hits += found is not None
        return found

    def store(self, key: AggregateKey, cached: CachedAggregate) -> None:
        self.stored.append(cached.version)
        super().store(key, cached)


type OpenStore = Callable[..., Any]


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.empty()


def options(**settings: object) -> StoreOptions:
    given = {"schema": f"answers_{uuid4().hex}", "auto_create": AutoCreate.CREATE_OR_UPDATE} | settings
    return StoreOptions(**given)  # type: ignore[arg-type]


@pytest.fixture
async def open_store(conninfo: str) -> AsyncIterator[OpenStore]:
    async with AsyncExitStack[Any]() as stack:

        async def create(
            *, register: Callable[[DocumentStore], None] | None = None, **settings: object
        ) -> DocumentStore:
            store = DocumentStore(conninfo, options(**settings))
            if register is not None:
                register(store)
            return await stack.enter_async_context(store)

        yield create


async def append(
    store: DocumentStore, stream_id: StreamId, *events: BaseModel | NewEvent[Any], tenant: str | None = None
) -> list[Event[Any]]:
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream_id, *events)
        await session.save_changes()
        return list(await session.events.fetch_stream(stream_id))


async def rows(conninfo: str, query: str) -> list[tuple[Any, ...]]:
    async with await psycopg.AsyncConnection.connect(conninfo) as connection:
        return await (await connection.execute(query.encode())).fetchall()


def snapshots(model: type[BaseModel], lifecycle: SnapshotLifecycle) -> Callable[[DocumentStore], None]:
    def register(store: DocumentStore) -> None:
        store.projections.snapshot(model, lifecycle)

    return register


# Listening


async def wait_for_listeners(conninfo: str, application: str, expected: int) -> None:
    query = f"select from pg_stat_activity where application_name = '{application}' and query ilike 'listen%'"
    async with asyncio.timeout(SOON.total_seconds()):
        while len(await rows(conninfo, query)) != expected:  # noqa: ASYNC110
            await asyncio.sleep(0.02)


@pytest.mark.baseline(
    f"{LISTENING}.disposing_a_daemon_closes_its_listen_connection_and_a_new_daemon_opens_one",
    f"{LISTENING}.the_listen_connection_is_closed_when_the_host_stops",
)
async def test_a_daemon_that_stops_no_longer_listens(conninfo: str) -> None:
    settings = options(notify_daemons=True)
    async with DocumentStore(make_conninfo(conninfo, application_name="listens"), settings) as store:
        store.projections.snapshot(Order, SnapshotLifecycle.ASYNC)
        for _ in range(2):
            async with store.projection_daemon(QUICK):
                await wait_for_listeners(conninfo, "listens", 1)
            await wait_for_listeners(conninfo, "listens", 0)


@pytest.mark.baseline(f"{LISTENING}.each_database_closes_its_own_listen_connection_when_the_host_stops")
async def test_daemons_of_several_databases_no_longer_listen(marten_databases: MartenDatabases) -> None:
    databases = {name: marten_databases.new(None) for name in ("first", "second")}
    tenancy = StaticDatabases(
        {name: (make_conninfo(conninfo, application_name=name), [name]) for name, conninfo in databases.items()}
    )
    async with MultiDatabaseStore(tenancy, options(notify_daemons=True)) as store:
        store.projections.snapshot(Order, SnapshotLifecycle.ASYNC)
        async with store.projection_daemon(QUICK):
            for name, conninfo in databases.items():
                await wait_for_listeners(conninfo, name, 1)
        for name, conninfo in databases.items():
            await wait_for_listeners(conninfo, name, 0)


# Importing


@pytest.mark.baseline(
    f"{BULK}.streaming_import_refills_sequences_across_multiple_blocks",
    f"{BULK}.batch_import_assigns_seq_ids_in_source_order_across_streams",
)
@pytest.mark.parametrize("rounds", [3, 700])
async def test_imports_keep_the_order_between_streams(open_store: OpenStore, rounds: int) -> None:
    """Also if there are more events than are stored at a time, which is 1000."""
    source, target = [await open_store(stream_identity=StreamIdentity.STRING) for _ in range(2)]
    for start in range(0, rounds, 100):
        async with source.lightweight_session() as session:
            for _ in range(min(100, rounds - start)):
                session.events.append("A", Added())
                session.events.append("B", Added())
            await session.save_changes()
    e = fields(Event)
    async with source.query_session() as session:
        states = await session.events.query_stream_states().to_list()
        events = await session.events.query_all_raw_events().order_by(e.version, e.stream_id).to_list()
    assert await target.import_events(states, events) == 2 * rounds
    async with target.query_session() as session:
        found = await session.events.query_all_raw_events().order_by(e.sequence).to_list()
    assert "".join(event.stream_id for event in found) == "AB" * rounds
    assert [event.version for event in found] == [version for version in range(1, rounds + 1) for _ in "AB"]


@pytest.mark.baseline(
    f"{EVENTS}.bulk_insert_events_regressions.bulk_inserted_streams_claim_their_identity_like_session_started_streams"
)
@pytest.mark.parametrize("tenancy", TenancyStyle)
@pytest.mark.parametrize("identity", StreamIdentity)
async def test_imported_streams_claim_their_id(
    open_store: OpenStore, identity: StreamIdentity, tenancy: TenancyStyle
) -> None:
    store: DocumentStore = await open_store(
        stream_identity=identity, tenancy=tenancy, partition_archived_streams=True, strict_stream_ids=True
    )
    tenant = "one" if tenancy is TenancyStyle.CONJOINED else None
    ids: list[Any] = [uuid4() if identity is StreamIdentity.GUID else f"stream {number}" for number in range(3)]
    await store.bulk_insert_streams(
        [NewStream(id=stream_id, events=[Added(), Added()]) for stream_id in ids[:2]], tenant=tenant
    )
    await append(store, ids[2], Added(), tenant=tenant)
    assert (await append(store, ids[0], Added(), tenant=tenant))[-1].version == 3
    for archived in (False, True):
        for stream_id in (ids[0], ids[2]):
            async with store.lightweight_session(tenant=tenant) as session:
                if archived:
                    session.events.archive_stream(stream_id)
                    await session.save_changes()
            async with store.lightweight_session(tenant=tenant) as session:
                session.events.start_stream(stream_id, Added())
                with pytest.raises(StreamAlreadyExistsError):
                    await session.save_changes()


# Progress


@pytest.mark.baseline(
    f"{PROGRESS}.deleting_one_permutation_leaves_every_other_grammar_intact",
    f"{PROGRESS}.default_shardkey_constructor_produces_All_and_deletes",
)
async def test_deleting_progress_by_name(open_store: OpenStore, conninfo: str) -> None:
    store: DocumentStore = await open_store()
    await append(store, uuid4(), Added())
    table = f"{store.options.schema}.mt_event_progression"
    names = [
        *("P:All", "P:events", "P:V2:All", "P:V2:events", "P:All:alpha", "P:events:bravo", "P:V2:All:delta"),
        *("P:V2:events:echo", "HighWaterMark"),
    ]
    values = ", ".join(f"('{name}', {3_000_000_000 + at}, 'continuous')" for at, name in enumerate(names))
    async with await psycopg.AsyncConnection.connect(conninfo) as connection:
        await connection.execute(f"insert into {table} (name, last_seq_id, mode) values {values}".encode())  # noqa: S608
    for name in ("P:V2:events:echo", "P:All", "P:V2:All:delta"):
        assert await store.delete_projection_progress(name)
        assert not await store.delete_projection_progress(name)
        names.remove(name)
        left = {each.name: each.sequence for each in await store.projection_progress()}
        assert sorted(left) == sorted(names)
        assert min(left.values()) >= 3_000_000_000


# Fetching by natural key


async def test_first_fetches_by_key_at_once(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(register=snapshots(Order, SnapshotLifecycle.INLINE))
    await append(store, uuid4(), Unrelated())

    async def fetch(number: int) -> None:
        async with store.lightweight_session() as session:
            stream = await session.events.fetch_for_writing(Order, Code(f"C-{number}"))
            assert stream.aggregate is None

    await asyncio.gather(
        *(fetch(number) for number in range(8)), *(append(store, uuid4(), Unrelated()) for _ in range(8))
    )
    order = uuid4()
    await append(store, order, Opened(code=Code("C-3")), Added())
    async with store.lightweight_session() as session:
        latest = await session.events.fetch_latest(Order, Code("C-3"))
        assert latest == await session.load(Order, order) == Order(id=order, code=Code("C-3"), total=1)


@pytest.mark.baseline(
    f"{SAFELY}.an_append_between_the_reads_is_counted_and_the_fetch_answers_at_its_version",
    f"{SAFELY}.an_expected_version_fails_at_the_fetch_after_an_append_between_the_reads",
    f"{SAFELY}.the_write_cache_holds_the_aggregate_at_the_version_it_folded_to",
)
@pytest.mark.parametrize("cached", [False, True])
@pytest.mark.parametrize("by_key", [False, True])
@pytest.mark.parametrize("lifecycle", [None, SnapshotLifecycle.ASYNC])
async def test_an_event_arrives_between_the_reads(
    open_store: OpenStore,
    monkeypatch: pytest.MonkeyPatch,
    lifecycle: SnapshotLifecycle | None,
    *,
    by_key: bool,
    cached: bool,
) -> None:
    """Whatever the fetch has read, the document has as many events as the version says."""
    cache = Cache()

    def register(store: DocumentStore) -> None:
        if lifecycle is None:
            store.projections.live_stream_aggregation(Order)
        else:
            store.projections.snapshot(Order, lifecycle)
        if cached:
            store.events.cache_for_writing(Order)

    store: DocumentStore = await open_store(register=register, aggregate_write_cache=cache)
    order = uuid4()
    await append(store, order, Opened(code=Code("A")), Added())
    key: Any = Code("A") if by_key else order

    async def fetch(expected_version: int | None = None) -> tuple[int, int]:
        async with store.lightweight_session() as session:
            stream = await session.events.fetch_for_writing(Order, key, expected_version=expected_version)
            assert stream.aggregate is not None
            result = stream.current_version, stream.aggregate.total
            await session.save_changes()
            return result

    read, interferes = QueryEventStore.fetch_stream, True

    async def late(self: QueryEventStore, *args: Any, **settings: Any) -> object:  # noqa: ANN401
        nonlocal interferes
        if interferes:
            interferes = False
            await append(store, order, Added())
        return await read(self, *args, **settings)

    together = QueryEventStore._fetch_stream_row_and_events

    async def late_together(self: QueryEventStore, stream_id: StreamId) -> tuple[Any, list[Any]]:
        """As if the event arrived after the database has read the row, and before it reads the events."""
        nonlocal interferes
        row, rows = await together(self, stream_id)
        if interferes:
            interferes = False
            await append(store, order, Added())
            _, rows = await together(self, stream_id)
        return row, rows

    monkeypatch.setattr(QueryEventStore, "_fetch_stream_row_and_events", late_together)
    monkeypatch.setattr(QueryEventStore, "fetch_stream", late)
    assert await fetch() == (3, 2)
    assert not interferes
    assert await fetch() == (3, 2)
    assert cache.hits == int(cached)

    async with store.lightweight_session() as session:
        cache.clear()
        interferes = True
        stream = await session.events.fetch_for_writing(Order, key)
        assert stream.current_version == 4
        stream.append(Added(amount=100))
        await session.save_changes()
        state = await session.events.fetch_stream_state(order)
        assert state is not None
        assert state.version == 5

    cache.clear()
    interferes = True
    with pytest.raises(StreamVersionError, match="6"):
        await fetch(5)
    assert not interferes


@pytest.mark.baseline(
    f"{EVENTS}.natural_key_cache_and_identity_map_matrix.the_write_cache_is_taken_however_it_was_seeded",
    f"{EVENTS}.caching_live_aggregates_for_writing.cold_fetch_matches_the_uncached_aggregate_and_seeds_the_cache",
    f"{EVENTS}.inline_cache_hit_query_counts.the_stream_still_sees_the_events_it_appended",
)
@pytest.mark.parametrize("take_by_key", [False, True])
@pytest.mark.parametrize("seed_by_key", [False, True])
@pytest.mark.parametrize("lifecycle", [None, SnapshotLifecycle.ASYNC, SnapshotLifecycle.INLINE])
async def test_the_cache_serves_ids_and_keys(
    open_store: OpenStore, lifecycle: SnapshotLifecycle | None, *, seed_by_key: bool, take_by_key: bool
) -> None:
    cache = Cache()

    def register(store: DocumentStore) -> None:
        if lifecycle is None:
            store.projections.live_stream_aggregation(Order)
        else:
            store.projections.snapshot(Order, lifecycle)
        store.events.cache_for_writing(Order)

    store: DocumentStore = await open_store(register=register, aggregate_write_cache=cache)
    order = uuid4()
    await append(store, order, Opened(code=Code("A")), Added())

    def reference(*, by_key: bool) -> Any:  # noqa: ANN401
        return Code("A") if by_key else order

    async with store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(Order, reference(by_key=seed_by_key))
        assert (cache.hits, stream.current_version, stream.aggregate) == (
            0,
            2,
            Order(id=order, code=Code("A"), total=1),
        )
        assert cache.stored == []
        stream.append(Added(amount=10))
        await session.save_changes()
        assert cache.stored == [3 if lifecycle is SnapshotLifecycle.INLINE else 2]
    await append(store, order, Added(amount=100))
    async with store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(Order, reference(by_key=take_by_key))
        assert stream.aggregate is not None
        assert (cache.hits, stream.current_version, stream.aggregate.total) == (1, 4, 111)
        stream.append(Added(amount=1000))
        await session.save_changes()
    async with store.lightweight_session() as session:
        latest = await session.events.fetch_latest(Order, Code("A"))
        assert latest is not None
        assert latest.total == 1111


@pytest.mark.baseline(
    f"{EVENTS}.async_fetch_by_natural_key_edge_cases.a_fetch_by_natural_key_leaves_a_snapshot_the_caller_loaded_alone"
)
async def test_a_loaded_document_stays_as_it_was(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(register=snapshots(Order, SnapshotLifecycle.ASYNC))
    order = uuid4()
    await append(store, order, Opened(code=Code("A")), Added())
    await store.projection_daemon(QUICK).catch_up()
    await append(store, order, Added())
    async with store.identity_session() as session:
        loaded = await session.load(Order, order)
        latest = await session.events.fetch_latest(Order, Code("A"))
        assert loaded is not None
        assert latest is not None
        assert (loaded.total, latest.total) == (1, 2)


@pytest.mark.baseline(
    f"{EVENTS}.fetching_by_natural_key.natural_key_source_on_projection_class_with_string_streams",
)
async def test_keys_of_named_streams(open_store: OpenStore) -> None:
    class Listing(BaseModel):
        id: str
        code: Annotated[Code | None, NaturalKey()] = None
        total: int = 0

    class Listings(SingleStreamProjection[Listing]):
        @natural_key_source
        @applies
        def opened(self, event: Opened, listing: Listing) -> None:
            listing.code = event.code

        @applies
        def added(self, event: Added, listing: Listing) -> None:
            listing.total += event.amount

    def register(store: DocumentStore) -> None:
        store.projections.add(Listings(), ProjectionLifecycle.INLINE)

    store: DocumentStore = await open_store(register=register, stream_identity=StreamIdentity.STRING)
    await append(store, "SHELF-1", Opened(code=Code("978-0")), Added(amount=3))
    async with store.lightweight_session() as session:
        assert await session.events.fetch_latest(Listing, Code("978-0")) == Listing(
            id="SHELF-1", code=Code("978-0"), total=3
        )


# Projections


@pytest.mark.baseline(
    f"{EVENTS}.Bug_1723_inline_projections_get_cut_off.big_streams",
    f"{EVENTS}.inline_snapshot_reads_when_starting_streams"
    ".starting_string_keyed_streams_in_several_tenants_does_not_look_for_snapshots",
    f"{EVENTS}.multi_tenancy_and_event_capture.will_parameterize_tenant_id_when_checking_stream_version",
)
async def test_large_streams_of_tenants(open_store: OpenStore, caplog: pytest.LogCaptureFixture) -> None:
    store: DocumentStore = await open_store(
        register=snapshots(NamedOrder, SnapshotLifecycle.INLINE),
        stream_identity=StreamIdentity.STRING,
        tenancy=TenancyStyle.CONJOINED,
    )
    async with store.lightweight_session(tenant="one") as session:
        for tenant, count in (("one", 120), ("two", 300)):
            session.for_tenant(tenant).events.start_stream("order", *([Added()] * count))
        with caplog.at_level(logging.DEBUG, logger="pymarten"):
            await session.save_changes()
    # A stream that is new has no snapshot, so nobody looks for one.
    assert "insert into" in caplog.text.lower() or "mt_quick_append" in caplog.text
    looks = re.compile(r"select [^;]* from [^;]*mt_doc_namedorder", re.IGNORECASE)
    assert not looks.search(caplog.text)
    async with store.lightweight_session(tenant="three") as session:
        session.events.append("order", Added())
        await session.save_changes()
        session.events.append("order", Added())
        with caplog.at_level(logging.DEBUG, logger="pymarten"):
            await session.save_changes()
    assert looks.search(caplog.text)
    for tenant, count in (("one", 121), ("two", 301)):
        assert (await append(store, "order", Added(), tenant=tenant))[-1].version == count
        async with store.query_session(tenant=tenant) as session:
            assert await session.load(NamedOrder, "order") == NamedOrder(id="order", total=count)


@pytest.mark.baseline(
    f"{EVENTS}.SingleStreamProjectionTests"
    ".you_cannot_accidentally_try_to_add_single_stream_projection_through_the_snapshot"
)
def test_a_projection_is_no_snapshot() -> None:
    class Orders(SingleStreamProjection[Order]):
        @applies
        def added(self, event: Added, order: Order) -> None:
            order.total += event.amount

    store = DocumentStore("", StoreOptions())
    with pytest.raises(ConfigurationError, match=r"use add\(Orders"):
        store.projections.snapshot(Orders, SnapshotLifecycle.INLINE)  # type: ignore[arg-type]


@pytest.mark.baseline(
    f"{EVENTS}.advanced_async_tracking.rebuilding_async_projection_twice_does_not_violate_skips_pk_4530",
    f"{EVENTS}.single_property_async.start_and_append_events",
)
async def test_rebuilding_twice(open_store: OpenStore) -> None:
    class OnlyId(BaseModel):
        id: str

        @applies
        def added(self, _: Added) -> None:
            pass

    store: DocumentStore = await open_store(
        register=snapshots(OnlyId, SnapshotLifecycle.ASYNC), stream_identity=StreamIdentity.STRING
    )
    await append(store, "key", Added(), Added())
    daemon = store.projection_daemon(QUICK)
    for rebuilds in range(3):
        await (daemon.rebuild(OnlyId) if rebuilds else daemon.catch_up())
        async with store.query_session() as session:
            assert await session.load(OnlyId, "key") == OnlyId(id="key")


@pytest.mark.baseline(
    f"{EVENTS}.appending_events_shared_store_regressions.overwrite_events_then_occ_upsert_in_one_batch_does_not_throw"
)
async def test_overwriting_events_with_a_checked_document(open_store: OpenStore) -> None:
    class Checked(BaseModel):
        id: UUID
        name: str

    store: DocumentStore = await open_store(
        register=lambda store: store.documents.register(Checked, concurrency=Concurrency.OPTIMISTIC)
    )
    order = uuid4()
    events = await append(store, order, Added(), Added())
    async with store.lightweight_session() as session:
        for event in events:
            session.events.overwrite_event(event)
        session.store(Checked(id=order, name="projected"))
        await session.save_changes()
        assert await session.load(Checked, order) == Checked(id=order, name="projected")
        assert await session.events.fetch_stream(order) == events


@pytest.mark.baseline(
    f"{EVENTS}.aggregate_stream_into_samples.AggregatingStreamIntoShouldUseState",
    f"{EVENTS}.aggregate_stream_samples.AggregationWithWhenShouldGetTheCurrentState",
)
async def test_going_on_from_a_stored_state(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store()
    order = uuid4()
    await append(store, order, Opened(code=Code("A")), *([Added(amount=100)] * 3))
    async with store.lightweight_session() as session:
        state = await session.events.aggregate_stream(Order, order)
        assert state == Order(id=order, code=Code("A"), total=300)
        session.store(state)
        await session.save_changes()
    await append(store, order, *([Added(amount=100)] * 2))
    async with store.query_session() as session:
        stored = await session.load(Order, order)
        assert await session.events.aggregate_stream(Order, order, state=stored, from_version=5) == Order(
            id=order, code=Code("A"), total=500
        )


# The schema


@pytest.mark.baseline(
    f"{EVENTS}.always_create_event_store_objects.a_flags_off_store_does_not_drop_what_a_flags_on_store_created"
)
async def test_a_store_that_needs_less_keeps_what_is_there(conninfo: str) -> None:
    rich = options(event_metadata=True)
    async with DocumentStore(conninfo, rich) as store:
        await store.storage.apply_all_configured_changes_to_database()
        await append(store, uuid4(), Added())
    columns = f"select column_name from information_schema.columns where table_schema = '{rich.schema}' order by 1"  # noqa: S608
    before = await rows(conninfo, columns)
    for settings in (options(schema=rich.schema), rich):
        async with DocumentStore(conninfo, settings) as store:
            if settings is not rich:
                await store.storage.apply_all_configured_changes_to_database()
            await store.storage.assert_database_matches_configuration()
    assert await rows(conninfo, columns) == before


@pytest.mark.baseline(f"{EVENTS}.fetching_event_store_floor_by_time.find_the_floor")
async def test_the_first_event_since_a_time(open_store: OpenStore, conninfo: str) -> None:
    store: DocumentStore = await open_store()
    start = datetime(2024, 1, 1, tzinfo=UTC)
    for minutes, streams in ((0, 4), (5, 1), (5.5, 1)):
        for _ in range(streams):
            order = uuid4()
            await append(store, order, *([Added()] * 4))
            moment = start + timedelta(minutes=minutes)
            async with await psycopg.AsyncConnection.connect(conninfo) as connection:
                table = f"{store.options.schema}.mt_events"
                await connection.execute(
                    f"update {table} set timestamp = %s where stream_id = %s".encode(),  # noqa: S608
                    (moment, order),
                )
    e = fields(Event)
    async with store.query_session() as session:
        events = session.events.query_all_raw_events().order_by(e.sequence)
        found = await events.where(e.timestamp >= start + timedelta(seconds=3)).first()
        assert found is not None
        assert found.sequence == 17


# Saving again


@pytest.mark.baseline("CoreTests.Bug_5262_retry_loses_events.a_successful_retry_still_writes_its_events")
async def test_a_save_that_is_repeated_writes_everything_once(open_store: OpenStore, conninfo: str) -> None:
    store: DocumentStore = await open_store(
        register=lambda store: store.documents.register(Unique), stream_identity=StreamIdentity.STRING
    )
    names = [f"stream-{number}" for number in range(20)]
    for name in names:
        await append(store, name, Unrelated(name="first"))
    async with await psycopg.AsyncConnection.connect(conninfo) as connection:
        await connection.execute("create sequence attempts")
    async with store.lightweight_session() as session:
        for name in names:
            session.events.append(name, Unrelated(name=name))
            session.store(Unique(id=name))
        # The first attempt fails at its end like a deadlock. The sequence remembers that, unlike everything else.
        session.queue_sql(
            t"do $$ begin if nextval('attempts') = 1 then"
            t" raise exception 'again' using errcode = '40P01'; end if; end $$"
        )
        await session.save_changes()
    assert await rows(conninfo, "select last_value from attempts") == [(2,)]
    async with store.query_session() as session:
        assert await session.query(Unique).count() == len(names)
        for name in names:
            events = await session.events.fetch_stream(name)
            assert [(event.version, event.data) for event in events] == [
                (1, Unrelated(name="first")),
                (2, Unrelated(name=name)),
            ]
