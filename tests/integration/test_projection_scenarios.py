"""The same events lead to the same documents, no matter when a projection sees them. From ``DaemonTests``."""

from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack
from datetime import timedelta
from typing import Any, Self
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    Archived,
    AutoCreate,
    ConfigurationError,
    DaemonOptions,
    DocumentSession,
    DocumentStore,
    Event,
    EventProjection,
    EventSlice,
    MultiStreamProjection,
    NewEvent,
    ProjectionLifecycle,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    applies,
    projects,
)
from tests.database import MartenDatabases
from tests.loose import fields

QUICK = DaemonOptions(fast_polling=timedelta(milliseconds=10), slow_polling=timedelta(milliseconds=50))
SOON = timedelta(seconds=20)


def baseline(suite: str, names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"DaemonTests.{suite}.{name}" for name in names.split()))


class TripEvent(BaseModel):
    pass


class Started(TripEvent):
    day: int


class StartedAbroad(Started):
    country: str


class Stop(BaseModel):
    day: int
    distance: int


class Traveled(TripEvent):
    stops: list[Stop]


class VacationOver(TripEvent):
    pass


class Aborted(TripEvent):
    pass


class Repaired(BaseModel):
    """Not an event of a trip, so nothing here handles it."""


class Trip(BaseModel):
    id: UUID
    started: int
    traveled: int = 0
    events: int = 1
    version: int = 0

    @classmethod
    def create(cls, event: Event[Started]) -> Self:
        return cls(id=event.stream_id, started=event.data.day)  # type: ignore[arg-type]

    @applies
    def on_traveled(self, event: Traveled) -> None:
        self.traveled += sum(stop.distance for stop in event.stops)
        self.events += 1

    @applies
    def on_over(self, _: VacationOver) -> None:
        self.events += 1

    def should_delete(self, event: Aborted | VacationOver) -> bool:
        return isinstance(event, Aborted) or self.traveled > 1000


class Day(BaseModel):
    id: int
    started: int = 0
    distance: int = 0
    places: list[int] = []


class Days(MultiStreamProjection[Day]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Started, lambda event: event.day)
        self.fan_out(Traveled, lambda event: event.stops, before_grouping=True)
        self.identity(Stop, lambda stop: stop.day)

    @applies
    def on_started(self, _: Started, day: Day) -> None:
        day.started += 1

    @applies
    def on_stop(self, stop: Stop, day: Day) -> None:
        day.distance += stop.distance
        day.places.append(stop.distance)


class Note(BaseModel):
    id: UUID
    trip: UUID
    stops: int = 0
    longest: int = 0
    log: list[str] = []


class Notes(EventProjection):
    """Writes in every way that a session has, and reads what it wrote."""

    @projects
    def on_started(self, event: Event[Started]) -> Note:
        return Note(id=event.id, trip=event.stream_id)  # type: ignore[arg-type]

    @projects
    async def on_traveled(self, event: Event[Traveled], session: DocumentSession) -> None:
        n = fields(Note)
        session.patch_where(Note, n.trip == event.stream_id).increment(n.stops, len(event.data.stops))
        session.patch_where(Note, n.trip == event.stream_id)  # Changes nothing.
        for stop in event.data.stops:
            session.patch_where(Note, n.trip == event.stream_id, n.longest < stop.distance).set(
                n.longest, stop.distance
            ).append(n.log, f"{stop.distance}")

    @projects
    def on_aborted(self, event: Event[Aborted], session: DocumentSession) -> None:
        session.delete_where(Note, fields(Note).trip == event.stream_id)


type Get = Callable[..., Awaitable[DocumentStore]]


@pytest.fixture
async def get_store(marten_databases: MartenDatabases) -> AsyncIterator[Get]:
    async with AsyncExitStack[Any]() as stack:

        async def get(*projections: Any, lifecycle: ProjectionLifecycle, **settings: Any) -> DocumentStore:  # noqa: ANN401
            options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, **settings)
            store = DocumentStore(marten_databases.new(None), options)
            for projection in projections:
                store.projections.add(projection, lifecycle)
            return await stack.enter_async_context(store)

        yield get


async def everything[T: BaseModel](store: DocumentStore, model: type[T], tenant: str | None = None) -> list[T]:
    async with store.query_session(tenant=tenant) as session:
        return await session.query(model).order_by(fields(model).id).to_list()


@baseline(
    "build_aggregate_projection",
    """
    end_to_end_with_events_already_published build_with_multi_tenancy rebuild_the_projection
    rebuild_the_projection_clears_state rebuild_the_projection_by_supplying_the_projection_type
    rebuild_the_projection_by_supplying_the_projected_document_type delete_when_delete_event_happens
    conditional_deletes_through_lambda_conditions_on_event_only
    conditional_deletes_through_lambda_conditions_on_aggregate rebuild_with_interface_creation
    rebuild_with_abstract_creation
    """,
)
@baseline("multi_stream_projections", "run_end_to_end")
@baseline("async_projection_regressions", "should_have_tenancy_set_correctly correctly_apply_fanout_while_Inline")
@baseline(
    "event_projections_end_to_end",
    "run_simultaneously run_simultaneously_multitenancy rebuild",
)
@baseline(
    "EventProjectionWithCreate_follow_up_operations",
    "rebuild_with_follow_up_operations_should_work regular_usage_follow_up_operations_should_work",
)
@baseline("EventProjection_follow_up_operations", "rebuild_with_follow_up_operations_should_work")
@baseline("Bug_DeleteWhere_Operations_Should_Respect_Tenancy", "ShouldDelete_ForDeleteCondition_AfterRebuild")
@baseline("an_empty_patch_in_an_async_projection", "the_empty_patch_is_skipped_and_the_rest_of_the_batch_applies")
@baseline("Bug_5108_durable_allocation_fence", "the_fence_row_is_not_reported_as_projection_progress")
@baseline("rebuilding_an_inline_projection", "do_not_leave_behind_progressions")
@pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC])
@pytest.mark.parametrize("stepwise", [False, True])
@pytest.mark.parametrize("tenancy", TenancyStyle)
async def test_the_documents_are_always_the_same(
    get_store: Get, lifecycle: ProjectionLifecycle, tenancy: TenancyStyle, *, stepwise: bool
) -> None:
    store = await get_store(Days(), Notes(), lifecycle=lifecycle, tenancy=tenancy)
    store.projections.snapshot(Trip, SnapshotLifecycle[lifecycle.name])
    tenants = ["red", "blue"] if tenancy is TenancyStyle.CONJOINED else [None]
    short, long, aborted, unrelated = (UUID(int=number) for number in range(1, 5))
    saves: list[dict[UUID, list[BaseModel]]] = [
        {short: [Started(day=1)], long: [StartedAbroad(day=1, country="NO")], aborted: [Started(day=2)]},
        {
            short: [Traveled(stops=[Stop(day=1, distance=10), Stop(day=2, distance=20)]), Repaired()],
            long: [Traveled(stops=[Stop(day=2, distance=700)]), Traveled(stops=[Stop(day=3, distance=600)])],
            unrelated: [Repaired()],
        },
        {aborted: [Aborted()], short: [Traveled(stops=[])]},
        {short: [VacationOver()], long: [VacationOver()]},
    ]
    for save in saves:
        for tenant in tenants:
            async with store.lightweight_session(tenant=tenant) as session:
                for stream_id, events in save.items():
                    session.events.append(stream_id, *events)
                await session.save_changes()
        if stepwise:
            await store.projection_daemon(QUICK).catch_up()
    await store.projection_daemon(QUICK).catch_up()

    async def check() -> None:
        for tenant in tenants:
            [trip] = await everything(store, Trip, tenant)
            assert trip == Trip(id=short, started=1, traveled=30, events=4, version=5)
            assert await everything(store, Day, tenant) == [
                Day(id=1, started=2, distance=10, places=[10]),
                Day(id=2, started=1, distance=720, places=[20, 700]),
                Day(id=3, distance=600, places=[600]),
            ]
            notes = {note.trip: note for note in await everything(store, Note, tenant)}
            assert {trip: (note.stops, note.longest, note.log) for trip, note in notes.items()} == {
                short: (2, 20, ["10", "20"]),
                long: (2, 700, ["700"]),
            }

    await check()
    async with store.lightweight_session(tenant=tenants[0]) as session:
        session.store(Trip(id=uuid4(), started=99), Day(id=99), Note(id=uuid4(), trip=uuid4()))
        await session.save_changes()
    daemon = store.projection_daemon(QUICK)
    for projection in (Trip, Days, "Notes"):
        await daemon.rebuild(projection)
    await check()
    if lifecycle is ProjectionLifecycle.INLINE:
        assert [row.name for row in await store.projection_progress() if row.name != "HighWaterMark"] == []


class Entry(BaseModel):
    id: str
    name: str = ""


class Created(BaseModel):
    name: str


class Renamed(BaseModel):
    name: str


class Entries(SingleStreamProjection[Entry]):
    """Cannot handle an event before the first."""

    @applies
    def on_created(self, event: Created, entry: Entry) -> None:
        entry.name = event.name

    @applies
    def on_renamed(self, event: Renamed, entry: Entry) -> None:
        if not entry.name:
            raise ValueError("nothing to rename")
        entry.name += "/" + event.name


class Copy(Entry):
    pass


class Copies(SingleStreamProjection[Copy]):
    @applies
    def on_event(self, event: Created | Renamed, copy: Copy) -> None:
        copy.name += event.name


@baseline("Bug_2245_async_daemon_getting_stuck", "ErrorOnSyncProjection_ShouldNotBreakAsyncProjection")
async def test_a_save_that_an_inline_projection_refuses_does_not_stop_the_daemon(get_store: Get) -> None:
    store = await get_store(Entries(), lifecycle=ProjectionLifecycle.INLINE, stream_identity=StreamIdentity.STRING)
    store.projections.add(Copies(), ProjectionLifecycle.ASYNC)

    async def start(stream: str, *events: BaseModel) -> None:
        async with store.lightweight_session() as session:
            session.events.start_stream(stream, *events)
            await session.save_changes()

    async with store.projection_daemon(QUICK) as daemon:
        await start("a", Created(name="a"))
        await store.wait_for_non_stale_projection_data(SOON)
        for number in range(3):
            with pytest.raises(ValueError, match="nothing to rename"):
                await start(f"bad {number}", Renamed(name="x"))
        await start("b", Created(name="b"), Renamed(name="c"))
        await store.wait_for_non_stale_projection_data(SOON)
        assert daemon.failures == {}
    assert await everything(store, Entry) == [Entry(id="a", name="a"), Entry(id="b", name="b/c")]
    assert await everything(store, Copy) == [Copy(id="a", name="a"), Copy(id="b", name="bc")]


class Order(BaseModel):
    id: UUID
    done: bool = False

    @classmethod
    def create(cls, event: Event[Started]) -> Self:
        return cls(id=event.stream_id)  # type: ignore[arg-type]


class Invoice(BaseModel):
    id: UUID

    @classmethod
    def create(cls, event: Event[Created]) -> Self:
        return cls(id=event.stream_id)  # type: ignore[arg-type]


@baseline("daemon_projection_regressions", "owning_child_archives_stream_non_owning_child_is_a_noop")
async def test_only_a_part_with_a_document_archives_its_stream(get_store: Get) -> None:
    store = await get_store(lifecycle=ProjectionLifecycle.ASYNC)
    composite = store.projections.composite("Both")
    composite.snapshot(Order)
    composite.snapshot(Invoice)
    order, invoice, neither = uuid4(), uuid4(), uuid4()
    async with store.lightweight_session() as session:
        session.events.start_stream(order, Started(day=1), Archived(reason="done"))
        session.events.start_stream(invoice, Created(name="x"))
        session.events.start_stream(neither, Repaired(), Archived(reason="done"))
        await session.save_changes()
        await store.projection_daemon(QUICK).catch_up()
        states = [await session.events.fetch_stream_state(stream_id) for stream_id in (order, invoice, neither)]
    assert [state and state.is_archived for state in states] == [True, False, False]
    assert [found.id for found in await everything(store, Order)] == [order]
    assert [found.id for found in await everything(store, Invoice)] == [invoice]


def test_a_fan_out_without_documents_is_refused() -> None:
    class Lost(Days):
        def __init__(self) -> None:
            super().__init__()
            self.fan_out(Traveled, lambda event: event.stops)

    store = DocumentStore("", StoreOptions())
    with pytest.raises(ConfigurationError, match=r"Day loses what Traveled contains.*before_grouping"):
        store.projections.add(Lost(), ProjectionLifecycle.ASYNC)


class Seen(BaseModel):
    id: UUID


class Everything(EventProjection):
    @projects
    def on_any(self, event: Event[BaseModel]) -> Seen:
        return Seen(id=event.id)


@baseline("skipping_unknown_event_types_in_continuous_builds", "cleanly_skip_over_unknown_events")
async def test_event_types_that_nobody_knows_are_passed_over(get_store: Get) -> None:
    store = await get_store(Everything(), lifecycle=ProjectionLifecycle.ASYNC)
    store.projections.snapshot(Order, SnapshotLifecycle.ASYNC)
    known = NewEvent(Started(day=1)), NewEvent(Created(name="x"))
    async with store.lightweight_session() as session:
        stream_id = session.events.start_stream(None, known[0], Repaired(), known[1])
        await session.save_changes()
        session.queue_sql(t"update mt_events set type = 'from_another_application' where type = 'repaired'")
        await session.save_changes()
    async with store.projection_daemon(QUICK) as daemon:
        await store.wait_for_non_stale_projection_data(SOON)
        assert daemon.failures == {}
    assert {seen.id for seen in await everything(store, Seen)} == {event.id for event in known}
    assert [order.id for order in await everything(store, Order)] == [stream_id]


class Announced(BaseModel):
    started: int


class Loud(BaseModel):
    id: UUID
    started: int = 0


class Announcing(SingleStreamProjection[Loud]):
    @applies
    def on_started(self, _: Started, loud: Loud) -> None:
        loud.started += 1

    async def raise_side_effects(self, _: DocumentSession, changes: EventSlice[Loud], /) -> None:
        if changes.snapshot is not None:
            changes.append_event(Announced(started=changes.snapshot.started), stream_id=uuid4())


@baseline(
    "composite_rebuild_suppresses_side_effects", "side_effects_fire_continuously_but_not_during_a_composite_rebuild"
)
@baseline("side_effects_in_aggregations", "side_effects_do_not_happen_in_rebuilds")
@pytest.mark.parametrize("composite", [False, True])
async def test_a_rebuild_has_no_side_effects(get_store: Get, *, composite: bool) -> None:
    store = await get_store(lifecycle=ProjectionLifecycle.ASYNC)
    if composite:
        store.projections.composite("Loudly").add(Announcing())
    else:
        store.projections.add(Announcing(), ProjectionLifecycle.ASYNC)
    stream_id = uuid4()

    async def start() -> None:
        async with store.lightweight_session() as session:
            session.events.append(stream_id, Started(day=1))
            await session.save_changes()

    async def announced() -> list[int]:
        async with store.query_session() as session:
            query = session.events.query_raw_event_data_only(Announced)
            return sorted(event.started for event in await query.to_list())

    await start()
    daemon = store.projection_daemon(QUICK)
    await daemon.catch_up()
    assert await announced() == [1]
    await daemon.rebuild("Loudly" if composite else Announcing)
    await daemon.catch_up()
    assert await announced() == [1]
    await start()
    await daemon.catch_up()
    assert await announced() == [1, 2]
    assert await everything(store, Loud) == [Loud(id=stream_id, started=2)]
