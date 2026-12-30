"""Samples for the pages about projections, the daemon and subscriptions."""

from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, override
from uuid import UUID, uuid7

import pytest
from pydantic import BaseModel
from sqlalchemy import Column, Integer, MetaData, Numeric, String, Table, Uuid

from pymarten import (
    ActionType,
    AutoCreate,
    ChangeListener,
    ChangeSet,
    DaemonMode,
    DaemonOptions,
    DeadLetterEvent,
    DefinitionTracking,
    DocumentSession,
    DocumentStore,
    Event,
    EventGrouping,
    EventProjection,
    EventRange,
    EventSlice,
    EventSpan,
    FlatTableProjection,
    LateEventDetection,
    MessageBatch,
    MessageMetadata,
    MessageOutbox,
    MultiStreamProjection,
    ProjectionDeleted,
    ProjectionLifecycle,
    QuerySession,
    RebuildState,
    RebuildStrategy,
    References,
    SingleStreamProjection,
    SnapshotLifecycle,
    StartFrom,
    StoreOptions,
    Subscription,
    SubscriptionController,
    SubscriptionSession,
    Updated,
    VectorProjection,
    applies,
    fields,
    projects,
)
from pymarten.events.identity_rebuild import RebuildQueue
from pymarten.testing import ProjectionScenario, StubEventStream
from tests.database import MartenDatabases


# region sample_trip_events
class TripStarted(BaseModel):
    driver: str
    day: int


class Travelled(BaseModel):
    state: str
    miles: int


class TripEnded(BaseModel):
    day: int


class TripAborted(BaseModel):
    pass


type TripEvent = TripStarted | Travelled | TripEnded | TripAborted
# endregion


# region sample_self_aggregate
class Trip(BaseModel):
    id: UUID
    driver: str
    started_on: int
    ended_on: int | None = None
    miles: int = 0

    @classmethod
    def create(cls, event: Event[TripStarted]) -> Trip:
        return cls(id=event.stream_id, driver=event.data.driver, started_on=event.data.day)

    @applies
    def on_travelled(self, event: Travelled) -> None:
        self.miles += event.miles

    @applies
    def on_ended(self, event: TripEnded) -> None:
        self.ended_on = event.day

    def should_delete(self, _: TripAborted) -> bool:
        return True


# endregion


# region sample_single_stream_projection
class TripSummary(BaseModel):
    id: UUID
    driver: str
    states: list[str] = []
    changed_at: datetime | None = None
    changed_by: str | None = None


class TripSummaryProjection(SingleStreamProjection[TripSummary]):
    def create(self, event: Event[TripStarted]) -> TripSummary:
        return TripSummary(id=event.stream_id, driver=event.data.driver)

    @applies
    def on_travelled(self, event: Travelled, summary: TripSummary) -> None:
        summary.states.append(event.state)

    def should_delete(self, _: TripAborted) -> bool:
        return True

    @override
    def apply_metadata(self, snapshot: TripSummary, event: Event[Any]) -> TripSummary:
        snapshot.changed_at, snapshot.changed_by = event.timestamp, event.user_name
        return snapshot


# endregion


# region sample_explicit_projection
class TripStatus(BaseModel, frozen=True):
    id: UUID
    is_over: bool = False


class TripStatusProjection(SingleStreamProjection[TripStatus]):
    @override
    def evolve(self, status: TripStatus | None, trip_id: UUID, event: Event[TripEvent]) -> TripStatus | None:
        match event.data:
            case TripStarted():
                return TripStatus(id=trip_id)
            case TripEnded() if status:
                return status.model_copy(update={"is_over": True})
            case TripAborted():
                return None  # deletes the document
        return status


# endregion


# region sample_determine_action
class Membership(BaseModel):
    id: UUID
    name: str = ""


class Joined(BaseModel):
    name: str


class Left(BaseModel):
    pass


class MembershipProjection(SingleStreamProjection[Membership]):
    @override
    def determine_action(
        self, membership: Membership | None, member_id: UUID, events: Sequence[Event[Joined | Left]]
    ) -> tuple[Membership | None, ActionType]:
        match events[-1].data:
            case Joined(name=name):
                return Membership(id=member_id, name=name), ActionType.UNDELETE_AND_STORE
            case Left():
                return membership, ActionType.STORE_THEN_SOFT_DELETE
        return membership, ActionType.NOTHING


# endregion


# region sample_multi_stream_projection
class Driver(BaseModel):
    id: str
    trips: int = 0


class DriverProjection(MultiStreamProjection[Driver]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(TripStarted, lambda event: event.driver)

    @applies
    def on_started(self, _: TripStarted, driver: Driver) -> None:
        driver.trips += 1


# endregion


# region sample_custom_grouping
class DriverMiles(BaseModel):
    id: str
    miles: int = 0


async def group_by_driver(session: QuerySession, events: Sequence[Event[Any]], grouping: EventGrouping) -> None:
    travelled = [event for event in events if isinstance(event.data, Travelled)]
    trips = {trip.id: trip for trip in await session.load_many(Trip, {event.stream_id for event in travelled})}
    for event in travelled:
        if trip := trips.get(event.stream_id):
            grouping.add_event(trip.driver, event)


class DriverMilesProjection(MultiStreamProjection[DriverMiles]):
    def __init__(self) -> None:
        super().__init__()
        self.custom_grouping(group_by_driver)
        self.use_slice_index()  # so that one driver can be parked if something fails

    @applies
    def on_travelled(self, event: Travelled, driver: DriverMiles) -> None:
        driver.miles += event.miles


# endregion


# region sample_fan_out
class Sold(BaseModel):
    product: str
    quantity: int


class CartPaid(BaseModel):
    items: list[Sold]


class ProductSales(BaseModel):
    id: str
    sold: int = 0


class ProductSalesProjection(MultiStreamProjection[ProductSales]):
    def __init__(self) -> None:
        super().__init__()
        self.fan_out(CartPaid, lambda event: event.items, before_grouping=True)
        self.identity(Sold, lambda sold: sold.product)

    @applies
    def on_sold(self, sold: Sold, sales: ProductSales) -> None:
        sales.sold += sold.quantity


# endregion


# region sample_event_projection
class Stop(BaseModel):
    id: UUID
    trip_id: UUID
    state: str


class StopProjection(EventProjection):
    @projects
    def travelled(self, event: Event[Travelled]) -> Stop:
        return Stop(id=event.id, trip_id=event.stream_id, state=event.data.state)

    @projects
    async def aborted(self, event: Event[TripAborted], session: DocumentSession) -> None:
        session.delete_where(Stop, fields(Stop).trip_id == event.stream_id)


# endregion


# region sample_flat_table
class TripReport(FlatTableProjection):
    table = Table(
        "trip_report",
        MetaData(),
        Column("id", Uuid, primary_key=True),
        Column("driver", String),
        Column("miles", Integer),
        Column("status", String),
    )

    def __init__(self) -> None:
        super().__init__()
        self.project(TripStarted).map("driver").set("miles", 0).set("status", "started")
        self.project(Travelled).increment("miles", by="miles")
        self.project(TripEnded).set("status", "ended")
        self.delete(TripAborted)


# endregion


# region sample_flat_table_key
class DriverReport(FlatTableProjection):
    table = Table(
        "driver_report",
        MetaData(),
        Column("driver", String, primary_key=True),
        Column("trips", Integer),
        Column("bonus", Numeric),
    )

    def __init__(self) -> None:
        super().__init__()
        started = self.project(TripStarted, key="driver")
        started.increment("trips").map("bonus", lambda event: Decimal(event.day) / 10)


# endregion


# region sample_enrichment
class Person(BaseModel):
    id: str
    full_name: str


class NamedTrip(BaseModel):
    id: UUID
    driver_name: str = ""


class NamedTripProjection(SingleStreamProjection[NamedTrip]):
    def __init__(self) -> None:
        super().__init__()
        self.enrich_with(Person, TripStarted, lambda event: event.driver)

    def create(self, event: Event[TripStarted]) -> NamedTrip:
        return NamedTrip(id=event.stream_id)

    @applies
    def on_driver(self, event: References[Person], trip: NamedTrip) -> None:
        trip.driver_name = event.entity.full_name


# endregion


# region sample_side_effects
@dataclass(frozen=True)
class TripIsLong:
    trip_id: UUID


class LongTrip(BaseModel):
    pass


class WatchedTrip(BaseModel):
    id: UUID
    miles: int = 0
    is_long: bool = False


class WatchedTripProjection(SingleStreamProjection[WatchedTrip]):
    def create(self, event: Event[TripStarted]) -> WatchedTrip:
        return WatchedTrip(id=event.stream_id)

    @applies
    def on_travelled(self, event: Travelled, trip: WatchedTrip) -> None:
        trip.miles += event.miles

    @applies
    def on_long(self, _: LongTrip, trip: WatchedTrip) -> None:
        trip.is_long = True

    @override
    async def raise_side_effects(self, session: DocumentSession, changes: EventSlice[WatchedTrip], /) -> None:
        trip = changes.snapshot
        if trip is not None and trip.miles > 1000 and not trip.is_long:
            changes.append_event(LongTrip())
            changes.publish_message(TripIsLong(trip.id))


# endregion


# region sample_message_outbox
class PrintingBatch(MessageBatch):
    def __init__(self) -> None:
        self._messages: list[object] = []

    @override
    async def publish(self, message: object, metadata: MessageMetadata) -> None:
        self._messages.append(message)

    @override
    async def after_commit(self, session: DocumentSession) -> None:
        for message in self._messages:
            print("sent", message)  # give it to your message broker


class PrintingOutbox(MessageOutbox):
    @override
    async def create_batch(self, session: DocumentSession) -> MessageBatch:
        return PrintingBatch()


# endregion


# region sample_composite_stage
class Fleet(BaseModel):
    id: str
    miles: dict[str, int] = {}


class FleetProjection(MultiStreamProjection[Fleet]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Updated[Trip], lambda _: "all")
        self.identity(ProjectionDeleted[Trip], lambda _: "all")

    @applies
    def on_trip(self, event: Updated[Trip], fleet: Fleet) -> None:
        fleet.miles[str(event.entity.id)] = event.entity.miles

    @applies
    def on_trip_deleted(self, event: ProjectionDeleted[Trip], fleet: Fleet) -> None:
        fleet.miles.pop(str(event.identity), None)


# endregion


# region sample_subscription
class Invoicing(Subscription):
    event_types = (TripEnded,)
    start_from = StartFrom.first_run()
    batch_size = 100

    @override
    async def process_events(
        self, page: EventRange, controller: SubscriptionController, session: SubscriptionSession
    ) -> ChangeListener | None:
        for event in page.events:
            try:
                await send_invoice(event.id, event.stream_id)
            except ValueError as error:
                controller.record_dead_letter_event(event, error)  # skip this one
            except ConnectionError as error:
                controller.report_critical_failure(error, event.sequence - 1)  # try again later
                return None
        return None


# endregion


SENT: list[UUID] = []


async def send_invoice(key: UUID, trip_id: UUID) -> None:
    del key
    SENT.append(trip_id)


async def _trip(store: DocumentStore, *more: BaseModel) -> UUID:
    async with store.lightweight_session() as session:
        trip_id = session.events.start_stream(None, TripStarted(driver="alice", day=1), *more)
        await session.save_changes()
        assert isinstance(trip_id, UUID)
        return trip_id


async def test_inline_projections(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, replace(options, event_metadata=True))
    # region sample_register_projections
    store.projections.snapshot(Trip, SnapshotLifecycle.INLINE)
    store.projections.add(TripSummaryProjection(), ProjectionLifecycle.INLINE)
    store.projections.add(StopProjection(), ProjectionLifecycle.INLINE)
    store.projections.add(TripReport(), ProjectionLifecycle.INLINE)
    # endregion
    store.projections.add(TripStatusProjection(), ProjectionLifecycle.LIVE)
    store.projections.add(DriverReport(), ProjectionLifecycle.INLINE)
    async with store:
        # region sample_read_snapshot
        async with store.lightweight_session() as session:
            trip_id = session.events.start_stream(
                None, TripStarted(driver="alice", day=1), Travelled(state="TX", miles=9)
            )
            await session.save_changes()

            trip = await session.load(Trip, trip_id)
            t = fields(Trip)
            long = await session.query(Trip).where(t.miles > 5).to_list()
        # endregion
        assert trip is not None
        assert long == [trip]
        async with store.lightweight_session() as session:
            summary = await session.load(TripSummary, trip_id)
            assert summary is not None
            assert summary.states == ["TX"]
            assert await session.query(Stop).count() == 1
            status = await session.events.aggregate_stream(TripStatus, trip_id)
            assert status == TripStatus(id=trip.id)

            # region sample_query_rows
            rows = await session.query_rows((str, int), t"select driver, miles from trip_report where miles > {5}")
            # endregion
            assert rows == [("alice", 9)]


async def test_live_aggregation(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    # region sample_live_aggregation
    store.projections.live_stream_aggregation(Trip)
    # endregion
    async with store:
        trip_id = await _trip(store)
        async with store.query_session() as session:
            assert await session.events.aggregate_stream(Trip, trip_id) is not None


async def test_soft_deleted_aggregates(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    # region sample_register_determine_action
    store.projections.add(MembershipProjection(), ProjectionLifecycle.INLINE)
    store.documents.register(Membership, soft_deleted=True)
    # endregion
    async with store, ProjectionScenario(store) as scenario:
        member = await scenario.start_stream(None, Joined(name="Alice"))
        await scenario.append(member, Left())
        async with scenario.query_session() as query:
            assert await query.query(Membership).count() == 0
        await scenario.append(member, Joined(name="Alice K."))
        assert await scenario.load(Membership, member) == Membership(id=UUID(str(member)), name="Alice K.")


async def test_multi_stream_projections(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    store.projections.snapshot(Trip, SnapshotLifecycle.INLINE)
    store.projections.add(DriverProjection(), ProjectionLifecycle.ASYNC)
    store.projections.add(DriverMilesProjection(), ProjectionLifecycle.ASYNC)
    store.projections.add(ProductSalesProjection(), ProjectionLifecycle.ASYNC)
    async with store:
        await _scenario(store)


async def _scenario(store: DocumentStore) -> None:
    # region sample_projection_scenario
    async with ProjectionScenario(store) as scenario:
        trip_id = await scenario.start_stream(None, TripStarted(driver="alice", day=1))
        await scenario.append(trip_id, Travelled(state="TX", miles=100))

        assert await scenario.load(Driver, "alice") == Driver(id="alice", trips=1)
        assert await scenario.load(DriverMiles, "alice") == DriverMiles(id="alice", miles=100)
        # endregion

        # region sample_projection_scenario_session
        async with scenario.session() as session:
            session.events.append(uuid7(), CartPaid(items=[Sold(product="tea", quantity=2)]))
        async with scenario.query_session() as query:
            assert await query.query(ProductSales).to_list() == [ProductSales(id="tea", sold=2)]
        # endregion

    async with store.query_session() as session:
        # region sample_fetch_document_events
        found = await session.events.fetch_document_events(DriverMiles, "alice")
        steps = await session.events.step_through_all(DriverMiles, found.events)
        for step in steps["alice"]:
            print(step.event.sequence, step.after)
        # endregion
        # region sample_aggregate_to_many
        drivers = await session.events.query_all_raw_events().aggregate_to_many(Driver)
        # endregion
        assert drivers == [Driver(id="alice", trips=1)]


# region sample_stub_event_stream
def abort_if_empty(stream: StubEventStream[Trip]) -> None:
    if stream.aggregate is not None and stream.aggregate.miles == 0:
        stream.append(TripAborted())


def test_abort_if_empty() -> None:
    stream = StubEventStream(Trip(id=uuid7(), driver="alice", started_on=1))
    abort_if_empty(stream)
    assert stream.appended == [TripAborted()]


# endregion


async def test_enrichment(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    store.projections.add(NamedTripProjection(), ProjectionLifecycle.INLINE)
    async with store, store.lightweight_session() as session:
        session.store(Person(id="alice", full_name="Alice Smith"))
        await session.save_changes()
        trip_id = await _trip(store)
        assert await session.load(NamedTrip, trip_id) == NamedTrip(id=trip_id, driver_name="Alice Smith")


async def test_side_effects(dsn: str, options: StoreOptions, capsys: pytest.CaptureFixture[str]) -> None:
    # region sample_register_outbox
    store = DocumentStore(dsn, replace(options, message_outbox=PrintingOutbox()))
    store.projections.add(WatchedTripProjection(), ProjectionLifecycle.ASYNC)
    # endregion
    async with store:
        trip_id = await _trip(store, Travelled(state="TX", miles=1200))
        await store.projection_daemon().catch_up()
        await store.projection_daemon().catch_up()
        async with store.lightweight_session() as session:
            assert await session.load(WatchedTrip, trip_id) == WatchedTrip(id=trip_id, miles=1200, is_long=True)
            # region sample_publish_message
            session.publish_message(TripIsLong(trip_id))
            await session.save_changes()
            # endregion
    assert capsys.readouterr().out.count("sent TripIsLong") == 2


async def test_composite(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    # region sample_composite
    trips = store.projections.composite("Trips")
    trips.snapshot(Trip)
    trips.add(FleetProjection(), stage=2)
    # endregion
    async with store:
        trip_id = await _trip(store, Travelled(state="TX", miles=5))
        await store.projection_daemon().catch_up()
        async with store.query_session() as session:
            assert await session.load(Fleet, "all") == Fleet(id="all", miles={str(trip_id): 5})


async def test_subscription(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    # region sample_subscribe
    store.projections.subscribe(Invoicing())
    # endregion
    async with store:
        daemon = store.projection_daemon()
        await daemon.catch_up()
        trip_id = await _trip(store, TripEnded(day=2))
        await daemon.catch_up()
        assert trip_id in SENT
        # region sample_rewind_subscription
        await daemon.rewind_subscription(Invoicing, since=datetime.now(UTC) - timedelta(days=1))
        # endregion
        # region sample_dead_letters
        async with store.query_session() as session:
            skipped = await session.query(DeadLetterEvent).to_list()
        # endregion
        assert skipped == []


# region sample_versioned_projection
class DriverProjectionV2(DriverProjection):
    version = 2  # The documents are in mt_doc_driver_2.


# endregion


async def test_daemon(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    store.projections.snapshot(Trip, SnapshotLifecycle.ASYNC)
    store.projections.add(DriverProjectionV2(), ProjectionLifecycle.ASYNC)
    async with store:
        # region sample_daemon
        async with store.projection_daemon(DaemonOptions(mode=DaemonMode.HOT_COLD)) as daemon:
            print(daemon.running)
            # ... for example, serve requests here
        # endregion
        async with store.projection_daemon() as daemon, store.lightweight_session() as session:
            # region sample_wait_for_projections
            trip_id = session.events.start_stream(None, TripStarted(driver="alice", day=1))
            await session.save_changes()

            position = session.last_appended_position
            assert position is not None
            result = await store.wait_for_projections(position, Trip, timeout=timedelta(seconds=5))
            if result.reached:
                trip = await session.load(Trip, trip_id)
            # endregion
            assert result.reached
            assert trip is not None

            # region sample_query_non_stale
            t = fields(Trip)
            query = session.query_for_non_stale_data(Trip, timeout=timedelta(seconds=5))
            trips = await query.where(t.driver == "alice").to_list()
            await store.wait_for_non_stale_projection_data(timedelta(seconds=5))
            # endregion
            assert trips == [trip]

            # region sample_start_and_stop_projection
            await daemon.stop_projection(Trip)
            await daemon.start_projection(Trip)
            # endregion

            # region sample_projection_statuses
            for status in await store.projection_statuses():
                print(status.name, status.state, status.processed_sequence, status.event_store_sequence, status.error)
            # endregion

        # region sample_daemon_tasks
        daemon = store.projection_daemon()
        await daemon.catch_up()  # everything until now, and return
        await daemon.rebuild(Trip)
        await daemon.rebuild_all(at_once=2)
        await daemon.rebuild_identity(Trip, trip_id)
        await daemon.rebuild_identity_by_scan(Driver, "alice")
        # endregion

        # region sample_projection_progress
        for progress in await store.projection_progress():
            print(progress.projection, progress.version, progress.sequence, progress.status, progress.failure)
        trips_progress = await store.progress_of(Trip)
        # endregion
        assert trips_progress is not None

        # region sample_projection_backlog
        [waiting] = await store.count_events(
            EventSpan(after=trips_progress.sequence, up_to=trips_progress.sequence + 1000)
        )
        [oldest] = await store.first_events_after(position)
        # endregion
        assert (waiting, oldest) == (0, None)

        # region sample_projection_floor
        await store.set_projection_floor(Trip, 0)
        await store.fetch_projection_floor(Trip)
        # endregion

        # region sample_correct_progress
        await store.correct_projection_progress()
        await store.delete_projection_progress("Trip:All")
        # endregion

        # region sample_high_water
        preview = await store.preview_high_water_advance()
        if preview.would_advance:
            await store.advance_high_water_mark_to_latest(expected=preview.mark)
        # endregion


class TripTotals(BaseModel):
    id: UUID
    miles: int = 0


# region sample_rebuild_by_identity
class TripTotalsProjection(SingleStreamProjection[TripTotals]):
    rebuild_strategy = RebuildStrategy.BY_IDENTITY
    rebuild_page_size = 500

    @applies
    def on_travelled(self, event: Travelled, totals: TripTotals) -> None:
        totals.miles += event.miles


# endregion


async def test_rebuilding_by_identity(dsn: str, options: StoreOptions, monkeypatch: pytest.MonkeyPatch) -> None:
    store = DocumentStore(dsn, options)
    store.projections.add(TripTotalsProjection(), ProjectionLifecycle.ASYNC)
    async with store, store.lightweight_session() as session:
        trip_id = session.events.start_stream(None, Travelled(state="Texas", miles=100))
        await session.save_changes()
        daemon = store.projection_daemon(DaemonOptions(park_failures=False))
        with monkeypatch.context() as patch:
            patch.setattr(RebuildQueue, "complete", None)
            with pytest.raises(TypeError):
                await daemon.rebuild(TripTotalsProjection)
        # region sample_resume_rebuild
        for plan in await daemon.rebuild_plans(TripTotalsProjection):
            print(plan.state, plan.completed, plan.failed, plan.total)

        await daemon.resume_rebuild(TripTotalsProjection)  # the rest, up to the last event at its start
        await daemon.abandon_rebuild(TripTotalsProjection)  # or delete what it has built
        await daemon.rebuild(TripTotalsProjection)  # or start anew
        # endregion
        assert plan.state is RebuildState.REBUILDING
        totals = await session.load(TripTotals, trip_id)
        assert totals is not None
        assert totals.miles == 100


def test_shard_count(options: StoreOptions) -> None:
    store = DocumentStore("dbname=shop", options)
    # region sample_shard_count
    store.projections.snapshot(Trip, SnapshotLifecycle.ASYNC, shard_count=4)
    # endregion
    assert [each.shard_count for each in store.projections.asynchronous if not isinstance(each, Subscription)] == [4]


def test_daemon_options(options: StoreOptions) -> None:
    # region sample_daemon_options
    daemon_options = DaemonOptions(
        mode=DaemonMode.HOT_COLD,
        batch_size=1000,
        skip_live_gap_after=timedelta(minutes=5),
        status_heartbeat=timedelta(seconds=30),
        only=frozenset({"Trip"}),
    )
    store = DocumentStore(
        "dbname=shop",
        replace(options, notify_daemons=True, late_events=LateEventDetection(window=timedelta(hours=2))),
    )
    # endregion
    assert daemon_options.batch_size == 1000
    assert store.options.notify_daemons


class Fragile(BaseModel):
    id: UUID
    miles: int = 0


class FragileProjection(SingleStreamProjection[Fragile]):
    is_fixed = False

    def create(self, event: Event[TripStarted]) -> Fragile:
        return Fragile(id=event.stream_id)

    @applies
    def on_travelled(self, event: Travelled, fragile: Fragile) -> None:
        if not self.is_fixed and event.miles < 0:
            raise ValueError("cannot drive backwards")
        fragile.miles += event.miles


async def test_parked(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    projection = FragileProjection()
    store.projections.add(projection, ProjectionLifecycle.ASYNC)
    async with store:
        trip_id = await _trip(store, Travelled(state="TX", miles=-5))
        other = await _trip(store, Travelled(state="TX", miles=-5))
        daemon = store.projection_daemon()
        await daemon.catch_up()
        assert len(await daemon.parked_identities()) == 2
        # region sample_parked
        for parked in await daemon.parked_identities(Fragile):
            print(parked.identity, parked.event_type, parked.exception_message, parked.parked_at)
        # endregion
        projection.is_fixed = True
        # region sample_replay_parked
        await daemon.replay_parked_identity(Fragile, trip_id)  # after you have fixed the projection
        await daemon.replay_parked_identities(Fragile, oldest=100)  # or many at once
        # endregion
        # region sample_discard_parked
        await daemon.discard_parked_identity(Fragile, trip_id)  # give up the events that still fail
        # endregion
        assert not await daemon.parked_identities()
        async with store.query_session() as session:
            assert await session.load(Fragile, other) == Fragile(id=other, miles=-5)


# region sample_change_listener
class CacheRefresher(ChangeListener):
    @override
    async def after_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
        for document in (*changes.inserted, *changes.updated):
            print("refresh", type(document).__name__)


# endregion


async def test_change_listener(dsn: str, options: StoreOptions, capsys: pytest.CaptureFixture[str]) -> None:
    # region sample_async_listeners
    store = DocumentStore(dsn, replace(options, async_listeners=(CacheRefresher(),)))
    # endregion
    store.projections.snapshot(Trip, SnapshotLifecycle.ASYNC)
    async with store:
        await _trip(store)
        await store.projection_daemon().catch_up()
    assert "refresh Trip" in capsys.readouterr().out


# region sample_vector_projection
async def embed(texts: list[str]) -> list[list[float]]:
    return [[float(len(text)), 1.0, 0.0] for text in texts]  # Ask a model for these.


class ProductDescribed(BaseModel):
    name: str
    description: str


class ProductRemoved(BaseModel):
    pass


class ProductVectors(VectorProjection):
    table_name = "product_vectors"

    def __init__(self) -> None:
        super().__init__(embed, dimensions=3)
        self.map(ProductDescribed, lambda event: f"{event.name} {event.description}")
        self.delete(ProductRemoved)


# endregion


async def test_vector_projection(vector_databases: MartenDatabases, options: StoreOptions) -> None:
    store = DocumentStore(vector_databases.new(None), options)
    store.projections.add(ProductVectors(), ProjectionLifecycle.ASYNC)
    async with store, store.lightweight_session() as session:
        session.events.append(uuid7(), ProductDescribed(name="tea", description="green"))
        await session.save_changes()
        await store.projection_daemon().catch_up()
        # region sample_vector_projection_search
        [vector] = await embed(["something to drink"])
        for match in await session.vector_projection_search(ProductVectors, vector, limit=5):
            print(match.id, match.distance, match.text)
        # endregion
        assert match.text == "tea green"


async def test_tracking_definitions(marten_databases: MartenDatabases) -> None:
    conninfo = marten_databases.new(StoreOptions())
    # region sample_track_definitions
    options = StoreOptions(track_definitions=DefinitionTracking.WARN)
    # endregion
    options = replace(options, auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(conninfo, options) as store:
        store.projections.snapshot(Trip, SnapshotLifecycle.INLINE)
        # region sample_accept_definition
        await store.accept_projection_definition("Trip")
        # endregion
        assert [state.is_mixed for state in await store.projection_definitions()] == [False]
