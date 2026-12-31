"""Streams whose events are replaced by a snapshot. Ports ``StreamCompactingCompliance``."""

from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Any, override
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    Compacted,
    CompactingTooEarlyError,
    ConfigurationError,
    DocumentSession,
    DocumentStore,
    Event,
    EventNotFoundError,
    EventProjection,
    EventRange,
    ProjectionLifecycle,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    Subscription,
    SubscriptionController,
    SubscriptionSession,
    TenancyStyle,
    applies,
    projects,
)
from pymarten.errors import StreamId
from tests.database import MartenDatabases

INLINE, ASYNC = SnapshotLifecycle.INLINE, SnapshotLifecycle.ASYNC


def ports(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"StreamCompactingCompliance.{name}" for name in names))


class MeterInstalled(BaseModel):
    location: str


class MeterRead(BaseModel):
    reading: int


class MeterServiced(BaseModel):
    pass


class MeterRetired(BaseModel):
    pass


class _Meter(BaseModel):
    location: str = ""
    total: int = 0
    read_count: int = 0
    service_count: int = 0

    @applies
    def on_installed(self, event: MeterInstalled) -> None:
        self.location = event.location

    @applies
    def on_read(self, event: MeterRead) -> None:
        self.total += event.reading
        self.read_count += 1

    @applies
    def on_serviced(self, _: MeterServiced) -> None:
        self.service_count += 1

    def should_delete(self, _: MeterRetired) -> bool:
        return True


class Meter(_Meter):
    id: UUID


class KeyedMeter(_Meter):
    id: str


class Location(BaseModel):
    id: UUID
    name: str = ""


class Locations(SingleStreamProjection[Location]):
    """Another view of the same stream."""

    @applies
    def on_installed(self, event: MeterInstalled, location: Location) -> None:
        location.name = event.location

    @applies
    def on_compacted(self, event: Compacted[Meter], location: Location) -> None:
        assert event.snapshot is not None
        location.name = f"{event.snapshot.location} (compacted)"


class Reading(BaseModel):
    id: UUID
    value: int


class Readings(EventProjection):
    @projects
    def on_read(self, event: Event[MeterRead]) -> Reading:
        return Reading(id=event.id, value=event.data.reading)


NINE = [
    MeterInstalled(location="Substation A"),
    MeterRead(reading=10),
    MeterRead(reading=20),
    MeterServiced(),
    MeterRead(reading=30),
    MeterRead(reading=40),
    MeterServiced(),
    MeterRead(reading=50),
    MeterRead(reading=60),
]
FOLDED = {"location": "Substation A", "total": 210, "read_count": 6, "service_count": 2}
FIRST_FIVE = {"location": "Substation A", "total": 60, "read_count": 3, "service_count": 1}
RETIRED = [NINE[0], NINE[1], NINE[2], MeterRetired()]

type Stores = Callable[..., AbstractAsyncContextManager[DocumentStore]]


@pytest.fixture
def stores(marten_databases: MartenDatabases) -> Stores:
    @asynccontextmanager
    async def open_store(**settings: Any) -> AsyncIterator[DocumentStore]:  # noqa: ANN401
        options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY, **settings)
        async with DocumentStore(marten_databases.new(options), options) as store:
            store.events.register(MeterInstalled, MeterRead, MeterServiced, MeterRetired)
            yield store

    return open_store


def meter(stream_id: StreamId, state: dict[str, Any]) -> Meter:
    return Meter.model_validate({"id": stream_id, **state})


async def start(store: DocumentStore, *events: BaseModel, tenant: str | None = None) -> StreamId:
    async with store.lightweight_session(tenant=tenant) as session:
        stream_id = session.events.start_stream(None, *(events or NINE))
        await session.save_changes()
        return stream_id


async def compact(
    store: DocumentStore,
    stream_id: StreamId,
    model: type[BaseModel] = Meter,
    *,
    version: int | None = None,
    tenant: str | None = None,
    archive: Callable[[DocumentSession, Sequence[Event[Any]]], Awaitable[None]] | None = None,
) -> bool:
    async with store.lightweight_session(tenant=tenant) as session:
        result = await session.events.compact_stream(model, stream_id, version=version, archive=archive)
        await session.save_changes()
        return result


async def fetch(store: DocumentStore, stream_id: StreamId, tenant: str | None = None) -> list[Event[Any]]:
    async with store.query_session(tenant=tenant) as session:
        return await session.events.fetch_stream(stream_id)


@pytest.mark.baseline(
    "EventSourcingTests.stream_compacting.end_to_end_guid_identification_at_latest",
    "EventSourcingTests.stream_compacting.end_to_end_string_identification_at_latest",
)
@pytest.mark.parametrize("identity", StreamIdentity)
@ports(
    "compacting_at_the_latest_leaves_a_single_compacted_event",
    "the_compacted_event_carries_the_folded_snapshot",
    "compacting_preserves_the_stream_version",
    "aggregating_a_compacted_stream_reproduces_the_pre_compaction_state",
    "appending_after_compacting_continues_the_stream",
    "compacting_twice_is_idempotent",
    "a_string_identified_stream_compacts_the_same_way",
    "compacting_infers_the_fold_for_an_unregistered_aggregate",
)
async def test_compacting_a_whole_stream(stores: Stores, identity: StreamIdentity) -> None:
    model: type[Meter | KeyedMeter] = Meter if identity is StreamIdentity.GUID else KeyedMeter
    async with stores(stream_identity=identity) as store:
        stream_id, other = await start(store), await start(store)
        assert await compact(store, stream_id, model)
        assert not await compact(store, stream_id, model)

        [event] = await fetch(store, stream_id)
        assert isinstance(event.data, Compacted)
        assert event.data.snapshot == model.model_validate({"id": stream_id, **FOLDED})
        assert stream_id in (event.data.previous_stream_id, event.data.previous_stream_key)
        assert event.version == 9
        assert len(await fetch(store, other)) == 9

        async with store.lightweight_session() as session:
            state = await session.events.fetch_stream_state(stream_id)
            assert state is not None
            assert (state.version, state.compacted_version) == (9, 9)
            assert await session.events.aggregate_stream(model, stream_id) == event.data.snapshot
            session.events.append(stream_id, MeterRead(reading=90))
            await session.save_changes()
            found = await session.events.aggregate_stream(model, stream_id)
            assert found is not None
            assert (found.location, found.total, found.read_count) == ("Substation A", 300, 7)

        # Again, now that there is a snapshot at the start.
        assert await compact(store, stream_id, model)
        [event] = await fetch(store, stream_id)
        assert (event.version, event.data.snapshot.total) == (10, 300)


@pytest.mark.baseline(
    "EventSourcingTests.stream_compacting.end_to_end_guid_identification_at_specified_version",
)
@ports(
    "compacting_at_a_version_keeps_the_events_after_it",
    "compacting_at_a_version_still_aggregates_to_the_whole_stream",
    "the_archiver_sees_the_events_that_are_about_to_be_replaced",
)
async def test_compacting_the_start_of_a_stream(stores: Stores) -> None:
    archived: list[Sequence[Event[Any]]] = []

    async def archive(session: DocumentSession, events: Sequence[Event[Any]]) -> None:
        archived.append(events)
        session.store(Reading(id=events[0].id, value=len(events)))

    async with stores() as store:
        stream_id = await start(store)
        before = await fetch(store, stream_id)
        assert await compact(store, stream_id, version=5, archive=archive)
        [first, *others] = await fetch(store, stream_id)
        assert first.version == 5
        assert first.data.snapshot == meter(stream_id, FIRST_FIVE)
        assert first.data.previous_stream_id == stream_id
        assert others == before[5:]
        assert archived == [before[:5]]
        async with store.query_session() as session:
            assert await session.events.aggregate_stream(Meter, stream_id) == meter(stream_id, FOLDED)
            assert await session.load(Reading, before[0].id) == Reading(id=before[0].id, value=5)
            state = await session.events.fetch_stream_state(stream_id)
            assert state is not None
            assert (state.version, state.compacted_version) == (9, 5)
            assert await session.events.aggregate_stream(Meter, stream_id, version=4) is None

        async with store.lightweight_session() as session:
            assert await session.events.compact_stream(Meter, stream_id, timestamp=before[7].timestamp)


@pytest.mark.compliance(
    "StreamCompactingCompliance.a_string_keyed_stream_folding_to_nothing_keeps_every_event",
)
@ports(
    "compacting_a_stream_that_does_not_exist_is_a_no_op",
    "a_stream_folding_to_nothing_keeps_every_event",
    "a_cutoff_folding_to_nothing_keeps_the_stream_that_carried_on_past_it",
    "the_archiver_is_not_told_about_a_compaction_that_will_not_happen",
)
@pytest.mark.baseline(
    "EventSourcingTests.stream_compacting.compacting_a_type_with_no_aggregation_conventions_is_refused",
    "EventSourcingTests.stream_compacting_safety.a_string_stream_folding_to_null_keeps_every_event",
)
@pytest.mark.parametrize("identity", StreamIdentity)
async def test_nothing_to_compact(stores: Stores, identity: StreamIdentity) -> None:
    async def archive(_: DocumentSession, events: Sequence[Event[Any]]) -> None:
        raise AssertionError(events)

    model = Meter if identity is StreamIdentity.GUID else KeyedMeter
    async with stores(stream_identity=identity) as store:
        unknown = uuid4() if identity is StreamIdentity.GUID else "unknown"
        assert not await compact(store, unknown, model, archive=archive)
        retired = await start(store, *RETIRED)
        assert not await compact(store, retired, model, archive=archive)
        assert [event.data for event in await fetch(store, retired)] == RETIRED
        carried_on = await start(store, *RETIRED, MeterInstalled(location="Substation C"), MeterRead(reading=5))
        assert not await compact(store, carried_on, model, version=4, archive=archive)
        assert len(await fetch(store, carried_on)) == 6
        with pytest.raises(ConfigurationError, match="cannot be built from events"):
            await compact(store, carried_on, Reading)


async def test_an_archive_that_fails(stores: Stores) -> None:
    async def fail(_: DocumentSession, __: Sequence[Event[Any]]) -> None:
        raise OSError("the bucket is full")

    async with stores() as store:
        stream_id = await start(store)
        async with store.lightweight_session() as session:
            with pytest.raises(OSError, match="bucket"):
                await session.events.compact_stream(Meter, stream_id, archive=fail)
            await session.save_changes()
        assert [event.data for event in await fetch(store, stream_id)] == NINE


async def test_two_sessions_that_compact_the_same_stream(stores: Stores) -> None:
    async with stores() as store:
        stream_id = await start(store)
        async with store.lightweight_session() as early, store.lightweight_session() as late:
            await early.events.compact_stream(Meter, stream_id, version=5)
            await late.events.compact_stream(Meter, stream_id)
            await late.save_changes()
            with pytest.raises(EventNotFoundError):
                await early.save_changes()
        [event] = await fetch(store, stream_id)
        assert event.data.snapshot == meter(stream_id, FOLDED)


async def test_the_same_stream_in_two_tenants(stores: Stores) -> None:
    async with stores(tenancy=TenancyStyle.CONJOINED) as store:
        stream_id = uuid4()
        for tenant in ("a", "b"):
            async with store.lightweight_session(tenant=tenant) as session:
                session.events.start_stream(stream_id, *NINE)
                await session.save_changes()
        assert await compact(store, stream_id, tenant="a")
        assert len(await fetch(store, stream_id, "a")) == 1
        assert [event.data for event in await fetch(store, stream_id, "b")] == NINE
        async with store.query_session(tenant="b") as session:
            state = await session.events.fetch_stream_state(stream_id)
            assert state is not None
            assert state.compacted_version == 0


@ports("rebuilding_an_inline_snapshot_over_a_stream_that_ends_compacted_reproduces_it")
async def test_an_inline_snapshot(stores: Stores) -> None:
    async with stores() as store:
        store.projections.snapshot(Meter, INLINE)
        stream_id = await start(store)
        await compact(store, stream_id)
        await store.projection_daemon().rebuild(Meter)
        async with store.lightweight_session() as session:
            assert await session.load(Meter, stream_id) == meter(stream_id, FOLDED)
            session.events.append(stream_id, MeterRead(reading=90))
            await session.save_changes()
            found = await session.load(Meter, stream_id)
            assert found is not None
            assert found.total == 300


@ports(
    "an_async_shard_folds_a_compacted_stream_from_the_marker",
    "an_async_snapshot_catches_up_and_rebuilds_over_a_stream_that_ends_compacted",
)
async def test_an_async_snapshot(stores: Stores) -> None:
    async with stores() as store:
        store.projections.snapshot(Meter, ASYNC)
        stream_id, continued, known = await start(store), await start(store), await start(store, *NINE[:4])
        await store.projection_daemon().catch_up()
        for each in (stream_id, continued):
            await compact(store, each)
        async with store.lightweight_session() as session:
            session.events.append(continued, MeterRead(reading=90))
            session.events.append(known, *NINE[4:])
            await session.save_changes()
        await compact(store, known)
        unseen = await start(store)
        await compact(store, unseen)

        async def check() -> None:
            async with store.query_session() as session:
                for each in (stream_id, known, unseen):
                    assert await session.load(Meter, each) == meter(each, FOLDED)
                found = await session.load(Meter, continued)
                assert found is not None
                assert (found.location, found.total, found.read_count) == ("Substation A", 300, 7)

        await store.projection_daemon().catch_up()
        await check()
        await store.projection_daemon().rebuild(Meter)
        await check()


@pytest.mark.compliance(
    "StreamCompactingCompliance.another_aggregates_async_projection_of_the_stream_still_blocks_compaction",
    "StreamCompactingCompliance.the_compacted_aggregates_own_async_projection_being_behind_does_not_block_compaction",
)
@pytest.mark.baseline(
    "EventSourcingTests.stream_compacting_and_async_shards.another_aggregates_async_projection_of_the_stream_still_blocks_compaction",
    "EventSourcingTests.stream_compacting_and_async_shards.the_compacted_aggregates_own_async_projection_being_behind_does_not_block_compaction",
    "EventSourcingTests.stream_compacting_and_async_shards.compaction_proceeds_once_every_shard_has_processed_the_events",
)
async def test_projections_that_have_not_seen_the_events(stores: Stores) -> None:
    async with stores() as store:
        store.projections.snapshot(Meter, ASYNC)
        store.projections.add(Readings(), ProjectionLifecycle.ASYNC)
        store.projections.add(Locations(), ProjectionLifecycle.ASYNC)
        stream_id = await start(store)
        with pytest.raises(CompactingTooEarlyError, match="Readings:All at 0, Location:All at 0") as error:
            await compact(store, stream_id)
        assert error.value.behind == {"Readings:All": 0, "Location:All": 0}
        await store.projection_daemon().catch_up()
        await start(store)
        assert await compact(store, stream_id)

        await store.projection_daemon().rebuild(Locations)
        async with store.query_session() as session:
            found = await session.load(Location, stream_id)
            assert found is not None
            assert found.name == "Substation A (compacted)"


class Listener(Subscription):
    def __init__(self) -> None:
        self.seen: list[int] = []

    @override
    async def process_events(self, page: EventRange, _: SubscriptionController, __: SubscriptionSession) -> None:
        self.seen += [event.data.reading for event in page.events if isinstance(event.data, MeterRead)]


@ports(
    "compaction_is_refused_while_an_async_projection_and_a_subscription_have_not_processed_the_events",
    "compaction_is_refused_while_only_a_subscription_is_behind",
    "compaction_proceeds_once_every_shard_has_processed_the_events",
)
@pytest.mark.parametrize("projection", [False, True])
async def test_subscriptions_that_have_not_seen_the_events(stores: Stores, *, projection: bool) -> None:
    listener = Listener()
    async with stores() as store:
        store.projections.subscribe(listener)
        behind = {"Listener:All": 0}
        if projection:
            store.projections.add(Readings(), ProjectionLifecycle.ASYNC)
            behind["Readings:All"] = 0
        stream_id = await start(store)
        with pytest.raises(CompactingTooEarlyError) as error:
            await compact(store, stream_id)
        assert error.value.behind == behind
        assert len(await fetch(store, stream_id)) == len(NINE)
        await store.projection_daemon().catch_up()
        assert await compact(store, stream_id)
        async with store.lightweight_session() as session:
            session.events.append(stream_id, MeterRead(reading=70), MeterRead(reading=80))
            await session.save_changes()
        await store.projection_daemon().catch_up()
        assert listener.seen == [10, 20, 30, 40, 50, 60, 70, 80]
        async with store.query_session() as session:
            found = await session.events.aggregate_stream(Meter, stream_id)
            assert found is not None
            assert (found.total, found.read_count) == (360, 8)
            assert await session.query(Reading).count() == (8 if projection else 0)


async def test_snapshots_that_dotnet_wrote(stores: Stores) -> None:
    async with stores() as store:
        # .NET leaves out the id, and early versions could write no snapshot at all.
        first = await start(store, Compacted[Meter](snapshot=meter(UUID(int=0), FOLDED)))
        second = await start(store, Compacted[Meter](snapshot=None), MeterRead(reading=7))
        async with store.query_session() as session:
            assert await session.events.aggregate_stream(Meter, first) == meter(first, FOLDED)
            found = await session.events.aggregate_stream(Meter, second)
            assert found == meter(second, {"total": 7, "read_count": 1})
