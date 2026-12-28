"""What applications do with events, from the scenarios and samples of .NET Marten."""

import asyncio
from collections.abc import Callable, Sequence
from datetime import date, timedelta
from typing import Any, override
from uuid import UUID, uuid4

import pytest
from psycopg import AsyncConnection
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    ConcurrencyError,
    ConfigurationError,
    DocumentStore,
    Event,
    MultiStreamProjection,
    ProjectionLifecycle,
    ProjectionsBehindError,
    QuerySession,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    Updated,
    applies,
    fields,
)
from tests.database import MartenDatabases

type MakeStore = Callable[..., DocumentStore]


class Red(BaseModel):
    number: int = 1


class Blue(BaseModel):
    number: int = 1


class Ended(BaseModel):
    pass


class Tally(BaseModel):
    id: UUID
    red: int = 0
    blue: int = 0

    @applies
    def on_red(self, event: Red) -> None:
        self.red += event.number

    @applies
    def on_blue(self, event: Blue) -> None:
        self.blue += event.number


@pytest.fixture
def make_store(marten_databases: MartenDatabases) -> MakeStore:
    conninfo = marten_databases.empty()

    def make(**settings: Any) -> DocumentStore:  # noqa: ANN401
        options = StoreOptions(schema=f"scenes_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, **settings)
        return DocumentStore(conninfo, options)

    return make


def baseline(suite: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"EventSourcingTests.{suite}.{name}" for name in names))


@baseline(
    "try_fast_forward_version",
    "does_no_harm_event_when_called_early",
    "append_successfully_after_initial_save_changes_async",
    "append_multiple_times",
)
@pytest.mark.parametrize("exclusive", [False, True])
async def test_going_on_with_a_saved_stream(make_store: MakeStore, *, exclusive: bool) -> None:
    async with make_store() as store:
        store.projections.snapshot(Tally, SnapshotLifecycle.INLINE)
        stream_id = uuid4()
        async with store.lightweight_session() as session:
            fetch = session.events.fetch_for_exclusive_writing if exclusive else session.events.fetch_for_writing
            stream = await fetch(Tally, stream_id)
            stream.fast_forward()
            stream.append(Red(), Blue())
            await session.save_changes()
            with pytest.raises(ConfigurationError, match="use fast_forward"):
                stream.append(Red())
            for version in (3, 4):
                stream.fast_forward()
                assert (stream.starting_version, stream.events) == (version - 1, ())
                stream.append(Red())
                assert stream.current_version == version
                await session.save_changes()
            assert await session.load(Tally, stream_id) == Tally(id=stream_id, red=3, blue=1)

            # Whoever else appends is noticed as always, also by a stream that only checks.
            stream.fast_forward()
            async with store.lightweight_session() as other:
                other.events.append(stream_id, Blue())
                await other.save_changes()
            stream.append(Red())
            with pytest.raises(ConcurrencyError):
                await session.save_changes()
            session.eject_all_pending_changes()
            with pytest.raises(ConfigurationError, match="was ejected"):
                stream.fast_forward()


async def test_a_stream_that_checks_goes_on_checking(make_store: MakeStore) -> None:
    async with make_store() as store, store.lightweight_session() as session, store.lightweight_session() as other:
        stream = await session.events.fetch_for_writing(Tally, uuid4())
        stream.always_enforce_consistency = True
        stream.append(Red())
        await session.save_changes()
        stream.fast_forward()
        assert stream.always_enforce_consistency
        await session.save_changes()
        other.events.append(stream.id, Red())
        await other.save_changes()
        stream.fast_forward()
        with pytest.raises(ConcurrencyError):
            await session.save_changes()


class TenantTally(BaseModel):
    id: str
    red: int = 0
    blue: int = 0


class TenantName(RootModel[str], frozen=True):
    pass


class NamedTally(TenantTally):
    id: TenantName  # type: ignore[assignment]


class CountsAll[T: TenantTally](MultiStreamProjection[T]):
    @applies
    def red(self, event: Red, tally: T) -> None:
        tally.red += event.number

    @applies
    def blue(self, event: Blue, tally: T) -> None:
        tally.blue += event.number


class Tallies(CountsAll[TenantTally]):
    def __init__(self) -> None:
        super().__init__()
        self.roll_up_by_tenant()


class NamedTallies(CountsAll[NamedTally]):
    def __init__(self) -> None:
        super().__init__()
        self.roll_up_by_tenant()


class Shared(BaseModel):
    id: str
    seen: list[tuple[str, int]] = []


class Together(MultiStreamProjection[Shared]):
    """Notes the order in which the events of all tenants arrive."""

    def __init__(self) -> None:
        super().__init__()
        self.across_tenants()
        self.identity(Red, lambda _: "red")

    @applies
    def red(self, event: Event[Red], shared: Shared) -> None:
        shared.seen.append((event.tenant_id, event.data.number))


class Total(BaseModel):
    id: str
    tenants: dict[str, int] = {}


class Totals(MultiStreamProjection[Total]):
    """Sums up what an earlier stage has built for each tenant."""

    def __init__(self) -> None:
        super().__init__()
        self.across_tenants()
        self.identity(Updated[TenantTally], lambda _: "all")

    @applies
    def updated(self, event: Updated[TenantTally], total: Total) -> None:
        total.tenants[event.entity.id] = event.entity.red


async def save(store: DocumentStore, tenant: str, *events: BaseModel) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        for event in events:
            session.events.start_stream(None, event)
        await session.save_changes()


LIFECYCLES = pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC])


@baseline("rolling_up_by_tenant", "track_totals_by_tenant_id", "track_totals_by_tenant_id_using_strong_typed_id")
@pytest.mark.baseline(
    "TenantPartitionedEventsTests.multi_stream_projection_rollup_by_tenant."
    "RollUpByTenant_produces_one_doc_per_tenant_aggregating_their_events",
    "TenantPartitionedEventsTests.multi_stream_projection_rollup_by_tenant."
    "RollUpByTenant_doc_for_tenant_A_only_aggregates_As_events",
)
@LIFECYCLES
@pytest.mark.parametrize("partitioned", [False, True])
async def test_one_document_for_each_tenant(
    make_store: MakeStore, lifecycle: ProjectionLifecycle, *, partitioned: bool
) -> None:
    async with make_store(tenancy=TenancyStyle.CONJOINED, partition_events_by_tenant=partitioned) as store:
        store.projections.add(Tallies(), lifecycle)
        store.projections.add(NamedTallies(), lifecycle)
        if partitioned:
            await store.storage.add_tenants(["one", "two"])
        await save(store, "one", Red(), Blue())
        await save(store, "two", Red(), Red(number=5))
        await store.projection_daemon().catch_up()
        expected = [TenantTally(id="one", red=1, blue=1), TenantTally(id="two", red=6)]
        async with store.query_session(tenant="one") as session:
            query = session.query(TenantTally).order_by(fields(TenantTally).id)
            assert await query.to_list() == expected
            assert await session.load(NamedTally, TenantName("two")) == NamedTally(id=TenantName("two"), red=6)
            async with store.lightweight_session(tenant="two") as other:
                other.store(TenantTally(id="one"), TenantTally(id="two"))
                await other.save_changes()
            if partitioned:
                await store.projection_daemon().rebuild(Tallies, tenant="two")
                assert await query.to_list() == [TenantTally(id="one"), expected[1]]
            await store.projection_daemon().rebuild(Tallies)
            assert await query.to_list() == expected
            events = session.events.query_all_raw_events().for_all_tenants()
            assert await events.aggregate_to_many(TenantTally) == expected


@baseline(
    "ConjoinedTenancyProjectionsTests",
    "ForEventsAppendedToTenantedSession_AndConjoinedTenancyProjection_ShouldBeUpdated",
)
@LIFECYCLES
@pytest.mark.parametrize("partitioned", [False, True])
async def test_documents_of_all_tenants(
    make_store: MakeStore, lifecycle: ProjectionLifecycle, *, partitioned: bool
) -> None:
    async with make_store(tenancy=TenancyStyle.CONJOINED, partition_events_by_tenant=partitioned) as store:
        store.projections.add(Together(), lifecycle)
        if partitioned:
            await store.storage.add_tenants(["one", "two"])
        await save(store, "one", Red(number=1), Blue())
        await save(store, "two", Red(number=2))
        await save(store, "one", Red(number=3))
        async with store.lightweight_session(tenant="one") as session:
            session.events.start_stream(None, Red(number=4))
            session.for_tenant("two").events.start_stream(None, Red(number=5))
            await session.save_changes()
        await store.projection_daemon().catch_up()
        await store.projection_daemon().rebuild(Together)
        expected = [("one", 1), ("two", 2), ("one", 3), ("one", 4), ("two", 5)]
        for tenant in ("one", "two"):
            async with store.query_session(tenant=tenant) as session:
                shared = await session.load(Shared, "red")
                assert shared is not None
                # Without a common sequence, only the events of each tenant have an order.
                assert (sorted(shared.seen) if partitioned else shared.seen) == (
                    sorted(expected) if partitioned else expected
                )
        with pytest.raises(ConfigurationError, match="has events of all tenants"):
            await store.projection_daemon().rebuild_identity_by_scan(Together, "red")


@LIFECYCLES
async def test_many_tenants_change_one_document(make_store: MakeStore, lifecycle: ProjectionLifecycle) -> None:
    tenants = [f"tenant{number}" for number in range(8)]
    async with make_store(tenancy=TenancyStyle.CONJOINED, partition_events_by_tenant=True) as store:
        store.projections.add(Together(), lifecycle)
        await store.storage.add_tenants(tenants)
        async with store.projection_daemon():
            for number in range(5):
                await asyncio.gather(*(save(store, tenant, Red(number=number)) for tenant in tenants))
            await store.wait_for_non_stale_projection_data(timedelta(seconds=30))
        async with store.query_session(tenant="tenant0") as session:
            shared = await session.load(Shared, "red")
        assert shared is not None
        assert sorted(shared.seen) == [(tenant, number) for tenant in tenants for number in range(5)]


async def test_stages_over_all_tenants(make_store: MakeStore) -> None:
    async with make_store(tenancy=TenancyStyle.CONJOINED) as store:
        composite = store.projections.composite("Overview")
        composite.add(Tallies())
        composite.add(Totals(), stage=2)
        await save(store, "one", Red(), Blue())
        await save(store, "two", Red(number=7))
        await store.projection_daemon().catch_up()
        async with store.query_session(tenant="two") as session:
            assert await session.load(Total, "all") == Total(id="all", tenants={"one": 1, "two": 7})


async def test_rules_that_do_not_go_together(make_store: MakeStore) -> None:
    async with make_store(tenancy=TenancyStyle.CONJOINED) as store:
        both = Together()
        both.roll_up_by_tenant()
        with pytest.raises(ConfigurationError, match="cannot have other rules"):
            store.projections.add(both, ProjectionLifecycle.ASYNC)
    async with make_store(tenancy=TenancyStyle.CONJOINED) as store:
        indexed = Together()
        indexed.use_slice_index()
        with pytest.raises(ConfigurationError, match="cannot have a slice index"):
            store.projections.add(indexed, ProjectionLifecycle.ASYNC)


class Booked(BaseModel):
    booking: int
    room: int
    guest: UUID
    first: date
    until: date
    guest_name: str | None = None


class LeftEarly(BaseModel):
    booking: int
    room: int
    first: date
    until: date


class Guest(BaseModel):
    id: UUID
    name: str


class Night(BaseModel):
    id: str
    booking: int | None = None
    guest: str | None = None


def nights(event: Booked | LeftEarly) -> list[str]:
    return [f"{event.room}:{event.first + timedelta(days=day)}" for day in range((event.until - event.first).days)]


class Nights(MultiStreamProjection[Night]):
    def __init__(self) -> None:
        super().__init__()
        self.identities(Booked, nights)
        self.identities(LeftEarly, nights)

    @override
    async def enrich_events(self, session: QuerySession, events: Sequence[Event[Any]]) -> None:
        booked = [event.data for event in events if isinstance(event.data, Booked)]
        guests = {guest.id: guest.name for guest in await session.load_many(Guest, {each.guest for each in booked})}
        for each in booked:
            each.guest_name = guests.get(each.guest)

    @applies
    def book(self, event: Booked, night: Night) -> None:
        night.booking, night.guest = event.booking, event.guest_name

    @applies
    def leave(self, event: LeftEarly, night: Night) -> None:
        if night.booking == event.booking:
            night.booking = night.guest = None


@baseline(
    "range_events_fan_out",
    "one_booking_reaches_every_night_and_is_enriched_on_each",
    "nights_created_earlier_in_the_same_batch_are_folded_with_the_rest",
)
@pytest.mark.parametrize("lifecycle", [ProjectionLifecycle.INLINE, ProjectionLifecycle.ASYNC])
async def test_an_event_about_many_documents(make_store: MakeStore, lifecycle: ProjectionLifecycle) -> None:
    async with make_store() as store:
        store.projections.add(Nights(), lifecycle)
        ada, monday = Guest(id=uuid4(), name="Ada"), date(2027, 3, 1)
        async with store.lightweight_session() as session:
            session.store(ada)
            await session.save_changes()
            session.events.start_stream(
                None,
                Booked(booking=1, room=101, guest=ada.id, first=monday, until=date(2027, 3, 5)),
                LeftEarly(booking=1, room=101, first=date(2027, 3, 3), until=date(2027, 3, 5)),
                Booked(booking=2, room=101, guest=uuid4(), first=date(2027, 3, 4), until=date(2027, 3, 5)),
            )
            await session.save_changes()
            await store.projection_daemon().catch_up()
            assert await session.query(Night).order_by(fields(Night).id).to_list() == [
                Night(id="101:2027-03-01", booking=1, guest="Ada"),
                Night(id="101:2027-03-02", booking=1, guest="Ada"),
                Night(id="101:2027-03-03"),
                Night(id="101:2027-03-04", booking=2),
            ]


class ByNumber(MultiStreamProjection[TenantTally]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Red, lambda event: str(event.number))
        self.identity(Blue, lambda event: str(event.number))

    @applies
    def red(self, event: Red, tally: TenantTally) -> None:  # noqa: ARG002
        tally.red += 1

    @applies
    def blue(self, event: Blue, tally: TenantTally) -> None:  # noqa: ARG002
        tally.blue += 1


@baseline("aggregate_to_many_tests", "finds_an_aggregate_projection_registered_inside_a_composite_projection")
async def test_aggregates_of_a_composite_projection(make_store: MakeStore) -> None:
    async with make_store() as store:
        store.projections.composite("Both").add(ByNumber())
        async with store.lightweight_session() as session:
            session.events.start_stream(None, Red(number=1), Blue(number=2), Red(number=1))
            await session.save_changes()
            found = await session.events.query_all_raw_events().aggregate_to_many(TenantTally)
        assert sorted(found, key=lambda each: each.id) == [TenantTally(id="1", red=2), TenantTally(id="2", blue=1)]


class MovedTo(BaseModel):
    stream: str


class Quest(BaseModel):
    id: str
    reds: int = 0

    @applies
    def red(self, _event: Red) -> None:
        self.reds += 1


@baseline("ScenarioCopyAndReplaceStream", "SampleCopyAndTransformStream")
async def test_replacing_a_stream_with_a_changed_copy(make_store: MakeStore) -> None:
    async with make_store(stream_identity=StreamIdentity.STRING) as store, store.lightweight_session() as session:
        session.events.start_stream("quest", Red(number=1), Blue(number=2), Red(number=3))
        await session.save_changes()
        events = await session.events.fetch_stream("quest")
        session.events.start_stream("copy", *(event.data for event in events if not isinstance(event.data, Blue)))
        stream = await session.events.fetch_for_writing(Quest, "quest", expected_version=len(events))
        stream.append(MovedTo(stream="copy"))
        await session.save_changes()
        session.events.archive_stream("quest")
        await session.save_changes()
        assert [event.data for event in await session.events.fetch_stream("copy")] == [Red(number=1), Red(number=3)]
        state = await session.events.fetch_stream_state("quest")
        assert state is not None
        assert (state.version, state.is_archived) == (4, True)


QUICK = timedelta(milliseconds=300)


@baseline(
    "querying_with_non_stale_data",
    "can_find_the_shards_for_an_aggregate",
    "try_to_use_wait_for_non_stale_data_by_aggregate_type",
    "try_to_query_for_non_stale_data_by_aggregate_type",
    "cleanly_query_with_no_data",
)
async def test_queries_that_wait_for_projections(make_store: MakeStore) -> None:
    async with make_store() as store:
        store.projections.snapshot(Tally, SnapshotLifecycle.ASYNC)
        store.projections.composite("Both").add(ByNumber())
        store.projections.snapshot(Quiet, SnapshotLifecycle.INLINE)
        async with store.lightweight_session() as session:
            query = session.query_for_non_stale_data(Tally, timedelta(seconds=20))
            assert await query.to_list() == []
            session.events.start_stream(None, Red(), Blue())
            await session.save_changes()
            impatient = session.query_for_non_stale_data(Tally, QUICK)
            with pytest.raises(ProjectionsBehindError, match="Tally:All at 0"):
                await impatient.count()
            with pytest.raises(ProjectionsBehindError, match="Tally:All at 0"):
                await impatient.limit(1).from_self().to_list()
            assert await session.query_for_non_stale_data(Tally, QUICK, or_stale=True).to_list() == []
            # An inline projection is never behind.
            assert await session.query_for_non_stale_data(Quiet, QUICK).to_list() == []
            with pytest.raises(ConfigurationError, match="no projection says that it stores Guest"):
                session.query_for_non_stale_data(Guest, QUICK)

            waiting = asyncio.create_task(query.where(fields(Tally).red == 1).order_by(fields(Tally).id).to_list())
            numbers = session.query_for_non_stale_data(TenantTally, timedelta(seconds=20))
            async with store.projection_daemon(), store.query_session() as other:
                assert [tally.red for tally in await waiting] == [1]
                assert await numbers.count() == 1
                for number in range(5):
                    session.events.start_stream(None, Red())
                    await session.save_changes()
                    # A batch can wait as well.
                    [count, _] = await other.batch(
                        other.query_for_non_stale_data(Tally, timedelta(seconds=20)).count(), other.query(Guest).count()
                    )
                    assert count == number + 2


async def test_only_the_events_of_the_tenant_matter(make_store: MakeStore) -> None:
    async with make_store(tenancy=TenancyStyle.CONJOINED, partition_events_by_tenant=True) as store:
        store.projections.snapshot(Tally, SnapshotLifecycle.ASYNC)
        await store.storage.add_tenants(["one", "two"])
        await save(store, "one", Red())
        async with store.query_session(tenant="two") as session:
            query = session.query_for_non_stale_data(Tally, QUICK)
            assert await query.count() == 0
            with pytest.raises(ProjectionsBehindError, match="Tally:All:one"):
                await query.for_all_tenants().count()


class Quiet(BaseModel):
    id: UUID

    @applies
    def end(self, event: Ended) -> None:
        pass


@baseline(
    "native_batch_reads",
    "load_many_by_guid_makes_one_round_trip",
    "load_many_keeps_the_contract_semantics",
    "load_many_with_no_ids_returns_empty_and_makes_no_round_trip",
    "load_many_is_not_bounded_by_a_parameter_ceiling",
    "fetch_many_for_writing_guards_each_stream_on_its_own_version",
    "fetch_many_for_writing_works_for_an_async_projected_aggregate",
    "fetch_many_for_writing_rejects_a_repeated_id",
    "fetch_many_for_writing_with_no_ids_returns_no_handles_and_makes_no_round_trip",
)
@pytest.mark.parametrize("lifecycle", [None, SnapshotLifecycle.INLINE, SnapshotLifecycle.ASYNC])
async def test_many_streams_at_once(make_store: MakeStore, lifecycle: SnapshotLifecycle | None) -> None:
    async with make_store() as store:
        if lifecycle is not None:
            store.projections.snapshot(Tally, lifecycle)
        ids = [uuid4() for _ in range(30)]
        async with store.lightweight_session() as session:
            for number, stream_id in enumerate(ids[:-1], 1):
                session.events.start_stream(stream_id, *[Red()] * number)
            await session.save_changes()

            before = session.request_count
            assert await session.events.fetch_many_for_writing(Tally, []) == []
            assert await session.load_many(Guest, []) == []
            assert session.request_count == before
            guests = [Guest(id=uuid4(), name=str(number)) for number in range(3)]
            session.store(*guests)
            await session.save_changes()
            before = session.request_count
            asked = [*(guest.id for guest in guests), *(uuid4() for _ in range(70_000))]
            assert sorted(guest.name for guest in await session.load_many(Guest, asked)) == ["0", "1", "2"]
            assert session.request_count == before + 1

            with pytest.raises(ValueError, match="more than once"):
                await session.events.fetch_many_for_writing(Tally, [ids[0], ids[0]])
            session.events.append(uuid4(), Blue())
            streams = await session.events.fetch_many_for_writing(Tally, reversed(ids))
            assert [stream.id for stream in streams] == ids[::-1]
            assert [stream.starting_version for stream in streams] == [0, *range(29, 0, -1)]
            assert [stream.aggregate.red if stream.aggregate else 0 for stream in streams] == [0, *range(29, 0, -1)]
            for stream in streams:
                stream.append(Blue())
            await session.save_changes()
            events = await session.events.query_all_raw_events().order_by(fields(Event).sequence).to_list()
            # They are saved in the order in which they were asked for.
            assert [event.stream_id for event in events[-30:]] == ids[::-1]

            first, second = await session.events.fetch_many_for_writing(Tally, ids[:2])
            async with store.lightweight_session() as other:
                other.events.append(second.id, Red())
                await other.save_changes()
            first.append(Red())
            await session.save_changes()
            second.fast_forward()
            second.append(Red())
            with pytest.raises(ConcurrencyError):
                await session.save_changes()


async def test_fetching_many_is_measured_for_each(make_store: MakeStore, monkeypatch: pytest.MonkeyPatch) -> None:
    measured: list[int] = []
    monkeypatch.setattr(
        "pymarten.events.operations.measure_fetch", lambda _type, _plan, events: measured.append(events)
    )
    async with make_store() as store, store.lightweight_session() as session:
        ids = [uuid4() for _ in range(4)]
        for number, stream_id in enumerate(ids, 1):
            session.events.start_stream(stream_id, *[Red()] * number)
        await session.save_changes()
        await session.events.fetch_many_for_writing(Tally, ids)
    assert sorted(measured) == [1, 2, 3, 4]


@pytest.mark.baseline(
    "DaemonTests.wait_for_non_stale_data_error_cases.a_timeout_during_the_first_round_trip_is_still_a_timeout_exception",
    "DaemonTests.wait_for_non_stale_data_error_cases.get_a_good_timeout_exception",
)
async def test_a_wait_ends_even_if_the_database_does_not_answer(make_store: MakeStore) -> None:
    async with make_store() as store:
        store.projections.snapshot(Tally, SnapshotLifecycle.ASYNC)
        async with store.lightweight_session() as session, store.lightweight_session() as blocking:
            session.events.start_stream(None, Red())
            await session.save_changes()
            with pytest.raises(ProjectionsBehindError, match=r"Tally:All at 0\. Is a daemon running"):
                await store.wait_for_non_stale_projection_data(QUICK)

            locked, release = asyncio.Event(), asyncio.Event()

            async def lock(connection: AsyncConnection[Any]) -> None:
                await connection.execute(t"lock table {store.options.schema:i}.mt_event_progression")
                locked.set()
                await release.wait()

            blocking.add_transaction_participant(lock)
            saving = asyncio.create_task(blocking.save_changes())
            await locked.wait()
            async with asyncio.timeout(10):
                with pytest.raises(TimeoutError, match="did not say in time"):
                    await store.wait_for_non_stale_projection_data(QUICK)
                assert await session.query_for_non_stale_data(Tally, QUICK, or_stale=True).to_list() == []
            release.set()
            await saving
