"""More of what ``DaemonTests`` say about composite projections, rebuilds and errors."""

import asyncio
from datetime import timedelta
from typing import override
from uuid import UUID, uuid4

import pytest
from psycopg import errors
from pydantic import BaseModel, Field

from pymarten import (
    DEFAULT_TENANT,
    DocumentSession,
    DocumentStore,
    Duplicate,
    EventProjection,
    EventRange,
    MultiStreamProjection,
    ProjectionsBehindError,
    SnapshotLifecycle,
    Subscription,
    SubscriptionController,
    SubscriptionSession,
    TenancyStyle,
    applies,
    projects,
)
from pymarten.testing import ProjectionScenario
from tests.integration.test_daemon_behaviour import ASYNC, DAEMON, QUICK, SOON, OpenStore, append, open_store

__all__ = ["open_store"]


class Started(BaseModel):
    day: int


class Travelled(BaseModel):
    day: int
    distance: float


class Ended(BaseModel):
    day: int


class Trip(BaseModel):
    id: UUID
    version: int = 0
    distance: float = 0
    ended: bool = False

    @applies
    def travelled(self, event: Travelled) -> None:
        self.distance += event.distance

    @applies
    def on_end(self, _: Ended) -> None:
        self.ended = True


class Day(BaseModel):
    id: int
    started: int = 0
    ended: int = 0


class Days(MultiStreamProjection[Day]):
    name = "Day"

    def __init__(self) -> None:
        super().__init__()
        self.identity(Started, lambda event: event.day)
        self.identity(Ended, lambda event: event.day)

    @applies
    def on_start(self, _: Started, day: Day) -> None:
        day.started += 1

    @applies
    def on_end(self, _: Ended, day: Day) -> None:
        day.ended += 1


class Metrics(BaseModel):
    id: UUID
    started: int = 0
    ended: int = 0

    @applies
    def on_start(self, _: Started) -> None:
        self.started += 1

    @applies
    def on_end(self, _: Ended) -> None:
        self.ended += 1


@pytest.mark.baseline(
    f"{DAEMON}.end_to_end_with_composite_projection.run_with_multiple_projections",
    f"{DAEMON}.composite_projection_regressions.the_composite_reports_the_document_types_its_members_write",
)
async def test_several_projections_together(open_store: OpenStore) -> None:
    def register(store: DocumentStore) -> None:
        trips = store.projections.composite("Trips")
        trips.snapshot(Trip)
        trips.add(Days())
        trips.snapshot(Metrics)

    store: DocumentStore = await open_store(register=register)
    assert {Trip, Day, Metrics} <= set(store.documents.models)
    streams = {uuid4(): number for number in range(10)}
    for stream, number in streams.items():
        await append(store, stream, Started(day=number % 4), Travelled(day=number, distance=number))
        if number % 2:
            await append(store, stream, Ended(day=5))
    async with store.projection_daemon(QUICK):
        await store.wait_for_non_stale_projection_data(SOON)
    progress = {each.name: each.sequence for each in await store.projection_progress()}
    assert [progress[name] for name in ("Trips:All", "Trip:All", "Day:All")] == [25, 25, 25]
    async with store.lightweight_session() as session:
        trips = {trip.id: trip for trip in await session.query(Trip).to_list()}
        assert {key: (trip.distance, trip.ended) for key, trip in trips.items()} == {
            stream: (number, bool(number % 2)) for stream, number in streams.items()
        }
        days = {day.id: (day.started, day.ended) for day in await session.query(Day).to_list()}
        assert days == {0: (3, 0), 1: (3, 0), 2: (2, 0), 3: (2, 0), 5: (0, 5)}
        for metrics in await session.query(Metrics).to_list():
            assert (metrics.started, metrics.ended) == (1, streams[metrics.id] % 2)
        for stream, trip in trips.items():
            assert await session.events.fetch_latest(Trip, stream) == trip
            assert (await session.events.fetch_for_writing(Trip, stream)).aggregate == trip


class ItemAdded(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str
    number: int = 0


class ItemRemoved(BaseModel):
    id: UUID


class Item(BaseModel):
    id: UUID
    name: str
    number: int = 0


class Items(EventProjection):
    @projects
    def added(self, event: ItemAdded, session: DocumentSession) -> None:
        session.insert(Item(id=event.id, name=event.name, number=event.number))

    @projects
    def removed(self, event: ItemRemoved, session: DocumentSession) -> None:
        session.delete(Item, event.id)

    @override
    def teardown_documents(self) -> list[type[BaseModel]]:
        return [Item]


COPIED = f"{DAEMON}.rebuild_with_bulk_copy_inserts"


@pytest.mark.baseline(
    f"{COPIED}.end_to_end_rebuild_matches_the_per_row_end_state",
    f"{COPIED}.end_to_end_rebuild_with_conjoined_multi_tenancy",
    f"{COPIED}.end_to_end_rebuild_with_mixed_operations_still_correct",
)
async def test_a_rebuild_gives_the_same_documents(open_store: OpenStore) -> None:
    """Those that a projection inserts, of two tenants, with some that are deleted again."""
    store: DocumentStore = await open_store(
        register=lambda store: store.projections.add(Items(), ASYNC), tenancy=TenancyStyle.CONJOINED
    )
    expected: dict[str, dict[UUID, Item]] = {"blue": {}, "green": {}}
    for tenant, streams in (("blue", 10), ("green", 7)):
        for stream in range(streams):
            events = [ItemAdded(name=f"{tenant} {stream}", number=number) for number in range(5)]
            *kept, gone = events
            await append(store, uuid4(), *events, ItemRemoved(id=gone.id), tenant=tenant)
            expected[tenant] |= {event.id: Item.model_validate(event.model_dump()) for event in kept}

    async def found() -> dict[str, dict[UUID, Item]]:
        result = {}
        for tenant in expected:
            async with store.query_session(tenant=tenant) as session:
                result[tenant] = {item.id: item for item in await session.query(Item).to_list()}
        return result

    async with store.projection_daemon(QUICK):
        await store.wait_for_non_stale_projection_data(SOON)
    assert await found() == expected
    await store.projection_daemon(QUICK).rebuild(Items)
    assert await found() == expected


@pytest.mark.baseline(
    f"{DAEMON}.rebuilds_with_serialization_or_poison_pill_events.rebuild_the_projection_happy_path",
)
async def test_rebuilding_what_a_running_daemon_has_built(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(
        register=lambda store: store.projections.snapshot(Trip, SnapshotLifecycle.ASYNC)
    )
    streams = {uuid4(): number for number in range(10)}
    async with store.projection_daemon(QUICK) as daemon:
        for stream, number in streams.items():
            await append(store, stream, *[Travelled(day=1, distance=2)] * (number + 1))
        await store.wait_for_non_stale_projection_data(SOON)
        await daemon.rebuild("Trip")
        async with store.query_session() as session:
            found = {trip.id: trip.distance for trip in await session.query(Trip).to_list()}
        assert found == {stream: 2.0 * (number + 1) for stream, number in streams.items()}
        assert not daemon.failures


class Fake(Subscription):
    async def process_events(
        self, page: EventRange, controller: SubscriptionController, session: SubscriptionSession
    ) -> None:
        pass


CONFIGURED = f"{DAEMON}.subscription_configuration"


@pytest.mark.baseline(
    f"{CONFIGURED}.register_subscription_and_part_of_shards", f"{CONFIGURED}.start_up_the_subscription"
)
async def test_a_subscription_runs(open_store: OpenStore) -> None:
    store: DocumentStore = await open_store(register=lambda store: store.projections.subscribe(Fake()))
    async with store.projection_daemon(QUICK) as daemon:
        async with asyncio.timeout(20):
            while not daemon.running:  # noqa: ASYNC110
                await asyncio.sleep(0.01)
        assert daemon.running == ["Fake"]
        await append(store, uuid4(), Started(day=1))
        await store.wait_for_non_stale_projection_data(SOON)
    assert "Fake:All" in {each.name for each in await store.projection_progress()}


class Strict(BaseModel):
    id: UUID
    needed: str | None = None

    @applies
    def on_start(self, _: Started) -> None:
        pass


@pytest.mark.baseline(f"{DAEMON}.wait_for_non_stale_data_error_cases.get_a_good_command_exception")
async def test_waiting_for_what_the_database_refuses(open_store: OpenStore) -> None:
    def register(store: DocumentStore) -> None:
        store.projections.snapshot(Strict, SnapshotLifecycle.ASYNC)
        store.documents.register(Strict, duplicated=[Duplicate("needed", not_null=True)])

    store: DocumentStore = await open_store(register=register)
    stream = uuid4()
    async with store.projection_daemon(QUICK) as daemon:
        await append(store, stream, Started(day=1))
        with pytest.raises(ProjectionsBehindError, match="Strict"):
            await store.wait_for_non_stale_projection_data(timedelta(seconds=2))
        assert isinstance(daemon.failures["Strict"], errors.NotNullViolation)
    async with store.query_session() as session:
        assert await session.load(Strict, stream) is None


@pytest.mark.baseline(f"{DAEMON}.event_projection_scenario_tests.happy_path_test_with_live_projection_multi_tenanted")
@pytest.mark.parametrize("tenant", [DEFAULT_TENANT, "blue"])
async def test_a_scenario_with_a_live_aggregate(open_store: OpenStore, tenant: str) -> None:
    store: DocumentStore = await open_store(
        register=lambda store: store.projections.live_stream_aggregation(Trip), tenancy=TenancyStyle.CONJOINED
    )
    stream = uuid4()
    async with ProjectionScenario(store, tenant=tenant) as scenario:
        await scenario.append(stream, Started(day=1), Travelled(day=1, distance=3))
        assert await scenario.load(Metrics, stream) is None
    async with store.query_session(tenant=tenant) as session:
        trip = await session.events.aggregate_stream(Trip, stream)
        assert trip is not None
        assert trip.distance == 3


class Kept[T](BaseModel):
    id: UUID
    starts: int = 0

    @applies
    def on_start(self, _: Started) -> None:
        self.starts += 1


class Listening(Subscription):
    def __init__(self, stream_type: type[BaseModel] | None = None) -> None:
        super().__init__()
        self.stream_type = stream_type
        self.seen: list[tuple[UUID | str, str | None]] = []

    @override
    async def process_events(
        self, page: EventRange, controller: SubscriptionController, session: SubscriptionSession
    ) -> None:
        self.seen += [(event.stream_id, event.aggregate_type) for event in page.events]


class Chosen(Listening):
    pass


FETCHING = f"{DAEMON}.fetching_events"


@pytest.mark.baseline(
    f"{FETCHING}.should_get_the_aggregate_type_name_if_exists",
    f"{FETCHING}.should_get_the_generic_aggregate_type_name_if_exists",
    f"{FETCHING}.filter_on_generic_aggregate_type_name_if_exists",
)
@pytest.mark.parametrize("tenancy", TenancyStyle)
@pytest.mark.parametrize(("aggregate", "alias"), [(Trip, "trip"), (Kept[Trip], "Kept<Trip>"), (Kept[int], "Kept<int>")])
async def test_events_know_the_type_of_their_stream(
    open_store: OpenStore, tenancy: TenancyStyle, aggregate: type[BaseModel], alias: str
) -> None:
    """It has the name that .NET gives it, also for generic types."""
    everything, some = Listening(), Chosen(aggregate)
    store: DocumentStore = await open_store(
        register=lambda store: [store.projections.subscribe(each) for each in (everything, some)], tenancy=tenancy
    )
    tenant = "a" if tenancy is TenancyStyle.CONJOINED else None
    plain, typed = uuid4(), uuid4()
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(plain, Started(day=1))
        session.events.start_stream(typed, Started(day=1), Ended(day=2), aggregate=aggregate)
        await session.save_changes()
        state = await session.events.fetch_stream_state(typed)
        assert state is not None
        assert state.aggregate_type == alias
    await store.projection_daemon(QUICK).catch_up()
    assert everything.seen == [(plain, None), (typed, alias), (typed, alias)]
    assert some.seen == [(typed, alias)] * 2
