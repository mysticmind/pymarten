"""What fetches, projections and the event store answer in cases that once went wrong in .NET."""

import asyncio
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
    ConfigurationError,
    DaemonOptions,
    DocumentStore,
    Event,
    NaturalKey,
    NewEvent,
    ProjectionLifecycle,
    SingleStreamProjection,
    SnapshotLifecycle,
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

    def take(self, key: AggregateKey) -> CachedAggregate | None:
        found = super().take(key)
        self.hits += found is not None
        return found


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


@pytest.mark.baseline(
    f"{LISTENING}.disposing_a_daemon_closes_its_listen_connection_and_a_new_daemon_opens_one",
    f"{LISTENING}.the_listen_connection_is_closed_when_the_host_stops",
)
async def test_a_daemon_that_stops_no_longer_listens(conninfo: str) -> None:
    async def listeners(expected: int) -> bool:
        query = "select from pg_stat_activity where application_name = 'listens' and query ilike 'listen%'"
        async with asyncio.timeout(SOON.total_seconds()):
            while len(await rows(conninfo, query)) != expected:  # noqa: ASYNC110
                await asyncio.sleep(0.02)
        return True

    settings = options(notify_daemons=True)
    async with DocumentStore(make_conninfo(conninfo, application_name="listens"), settings) as store:
        store.projections.snapshot(Order, SnapshotLifecycle.ASYNC)
        for _ in range(2):
            async with store.projection_daemon(QUICK):
                assert await listeners(1)
            assert await listeners(0)


# Importing


@pytest.mark.baseline(
    f"{BULK}.batch_import_assigns_seq_ids_in_source_order_across_streams",
    f"{BULK}.streaming_import_refills_sequences_across_multiple_blocks",
)
async def test_imports_keep_the_order_between_streams(open_store: OpenStore) -> None:
    source, target = [await open_store(stream_identity=StreamIdentity.STRING) for _ in range(2)]
    for stream_id, amount in (("A", 1), ("B", 1), ("A", 2), ("B", 2), ("A", 3), ("B", 3), ("A", 4)):
        await append(source, stream_id, Added(amount=amount))
    async with source.query_session() as session:
        states = await session.events.query_stream_states().to_list()
        events = await session.events.query_all_raw_events().to_list()
    await target.import_events(states, events)
    async with target.query_session() as session:
        found = await session.events.query_all_raw_events().to_list()
    assert "".join(event.stream_id for event in found) == "ABABABA"
    assert [event.version for event in found] == [1, 1, 2, 2, 3, 3, 4]
    assert [event.sequence for event in found] == list(range(1, 8))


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
    f"{PROGRESS}.writer_and_deleter_agree_on_identity_for_versioned_per_tenant_shard",
    f"{PROGRESS}.the_columns_are_read_without_the_obsolete_flag",
    f"{PROGRESS}.a_threshold_past_two_to_the_31_is_stored_and_read",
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


@pytest.mark.baseline(
    f"{RUNTIME}.a_projection_registered_after_the_first_save_still_runs_inline",
    f"{RUNTIME}.concurrent_first_fetches_register_one_projection_while_others_read",
    f"{RUNTIME}.a_fetch_that_finds_a_registration_in_flight_waits_for_its_table",
    f"{EVENTS}.nullable_natural_keys.a_nullable_struct_key_is_auto_registered_on_first_fetch",
)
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
    f"{EVENTS}.async_fetch_by_natural_key_edge_cases.a_write_cache_hit_answers_at_an_event_appended_between_its_reads",
    f"{EVENTS}.async_fetch_edge_cases.a_write_cache_hit_answers_at_an_event_appended_between_its_reads",
    f"{EVENTS}.async_fetch_edge_cases.the_stream_handle_from_a_fetch_that_saw_an_append_writes_at_the_newer_version",
)
@pytest.mark.parametrize("cached", [False, True])
@pytest.mark.parametrize("by_key", [False, True])
@pytest.mark.parametrize("lifecycle", [None, SnapshotLifecycle.ASYNC, SnapshotLifecycle.INLINE])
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

    assert await fetch() == (2, 1)
    read, interferes = QueryEventStore.fetch_stream, True

    async def late(self: QueryEventStore, *args: Any, **settings: Any) -> object:  # noqa: ANN401
        nonlocal interferes
        if interferes:
            interferes = False
            await append(store, order, Added())
        return await read(self, *args, **settings)

    monkeypatch.setattr(QueryEventStore, "fetch_stream", late)
    version, total = await fetch()
    assert total == version - 1
    interferes = False
    assert (await fetch())[1] == (await fetch())[0] - 1
    current = (await fetch())[0]
    with pytest.raises(StreamVersionError):
        await fetch(current - 1)
    async with store.lightweight_session() as session:
        stream = await session.events.fetch_for_writing(Order, key)
        stream.append(Added(amount=100))
        await session.save_changes()
    assert await fetch() == (current + 1, current - 1 + 100)


@pytest.mark.baseline(
    f"{EVENTS}.natural_key_cache_and_identity_map_matrix.the_write_cache_is_taken_however_it_was_seeded",
    f"{EVENTS}.natural_key_caching_and_identity_map.an_async_aggregate_is_taken_from_the_cache_by_its_mapped_key",
    f"{EVENTS}.natural_key_caching_and_identity_map.events_appended_since_a_fetch_are_folded_once",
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
        stream.append(Added(amount=10))
        await session.save_changes()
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
    f"{EVENTS}.natural_key_store_shapes.an_async_aggregate_without_revisions_is_fetched_by_key",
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
async def test_large_streams_of_tenants(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(
        register=snapshots(NamedOrder, SnapshotLifecycle.INLINE),
        stream_identity=StreamIdentity.STRING,
        tenancy=TenancyStyle.CONJOINED,
    )
    async with store.lightweight_session(tenant="one") as session:
        for tenant, count in (("one", 120), ("two", 300)):
            session.for_tenant(tenant).events.start_stream("order", *([Added()] * count))
        await session.save_changes()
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
    for _ in range(2):
        await daemon.rebuild(OnlyId)
        async with store.query_session() as session:
            assert await session.load(OnlyId, "key") == OnlyId(id="key")


@pytest.mark.baseline(
    f"{EVENTS}.appending_events_shared_store_regressions.overwrite_events_then_occ_upsert_in_one_batch_does_not_throw"
)
async def test_overwriting_events_with_a_checked_document(open_store: OpenStore) -> None:
    def register(store: DocumentStore) -> None:
        store.projections.snapshot(Order, SnapshotLifecycle.INLINE)

    store: DocumentStore = await open_store(register=register, event_metadata=True)
    order = uuid4()
    events = await append(store, order, Added(), Added())
    async with store.lightweight_session() as session:
        for event in events:
            session.events.overwrite_event(event)
        session.store(Order(id=uuid4(), total=7))
        await session.save_changes()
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
    async with DocumentStore(conninfo, options(schema=rich.schema)) as store:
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
