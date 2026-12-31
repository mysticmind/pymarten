"""Ports the parts of ``ParkedIdentityCompliance`` and ``DaemonErrorHandlingCompliance`` that PyMarten supports."""

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack
from dataclasses import replace
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DaemonMode,
    DaemonOptions,
    DeadLetterEvent,
    DocumentStore,
    Event,
    MultiStreamProjection,
    ParkedIdentity,
    ParkedLimitReachedError,
    ParkedOutcome,
    ProjectionDaemon,
    ProjectionLifecycle,
    SerializationError,
    ShardState,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    applies,
)
from pymarten.errors import StreamId
from pymarten.events.daemon import lock_id_for
from pymarten.events.model import blamed_event
from tests.database import MartenDatabases

SOON = timedelta(seconds=15)
QUICK = DaemonOptions(
    fast_polling=timedelta(milliseconds=10),
    slow_polling=timedelta(milliseconds=50),
    stale_gap_after=timedelta(milliseconds=300),
    heartbeat=timedelta(milliseconds=100),
)
SUITE = "ParkedIdentityCompliance"


def ports(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"{SUITE}.{name}" for name in names))


class Ticked(BaseModel):
    pass


class Poisoned(BaseModel):
    pass


class Counter(BaseModel):
    id: UUID
    version: int = 0
    ticks: int = 0
    sequences: list[int] = []


class KeyedCounter(Counter):
    id: str  # type: ignore[assignment]


class Counting[T: Counter](SingleStreamProjection[T]):
    def __init__(self) -> None:
        self.poisoned: set[StreamId] = set()
        self.error: Exception | None = None
        self.attempts = 0

    @applies
    def on_event(self, event: Event[Ticked] | Event[Poisoned], counter: T) -> None:
        self.attempts += 1
        counter.ticks += 1  # before it fails, to show that this is not kept
        if isinstance(event.data, Poisoned) and event.stream_id in self.poisoned:
            raise self.error or ValueError(f"{event.stream_id} is poisoned")
        counter.sequences.append(event.sequence)


class GuidCounting(Counting[Counter], SingleStreamProjection[Counter]):
    pass


class KeyedCounting(Counting[KeyedCounter], SingleStreamProjection[KeyedCounter]):
    pass


class World:
    """A store with one projection, that fails for the streams that are poisoned."""

    def __init__(self, conninfo: str, store: DocumentStore, projection: Counting[Any], tenant: str | None) -> None:
        self.conninfo, self.store, self.projection, self.tenant = conninfo, store, projection, tenant
        self.poisoned = projection.poisoned
        self.model: type[Counter] = projection.aggregate_type

    def new_id(self) -> StreamId:
        return uuid4() if self.model is Counter else f"counter/{uuid4()}"

    async def append(self, stream: StreamId, *events: BaseModel, tenant: str | None = None) -> None:
        async with self.store.lightweight_session(tenant=tenant or self.tenant) as session:
            session.events.append(stream, *events)
            await session.save_changes()

    async def load(self, stream: StreamId, tenant: str | None = None) -> Counter:
        async with self.store.query_session(tenant=tenant or self.tenant) as session:
            counter = await session.load(self.model, stream)
        assert counter is not None
        assert counter.ticks == len(counter.sequences)
        return counter

    async def sequences(self, stream: StreamId, tenant: str | None = None) -> list[int]:
        async with self.store.query_session(tenant=tenant or self.tenant) as session:
            return [event.sequence for event in await session.events.fetch_stream(stream)]

    async def wait(self) -> None:
        await self.store.wait_for_non_stale_projection_data(SOON)

    async def letters(self) -> list[DeadLetterEvent]:
        async with self.store.query_session(tenant=self.tenant) as session:
            return await session.query(DeadLetterEvent).to_list()

    def execute(self, query: str, *values: object) -> list[Any]:
        with psycopg.connect(self.conninfo, autocommit=True) as connection:
            cursor = connection.execute(query.encode(), values)
            return cursor.fetchall() if cursor.description else []


type NewWorld = Callable[..., Any]


@pytest.fixture
async def new_world(marten_databases: MartenDatabases) -> AsyncIterator[NewWorld]:
    async with AsyncExitStack[Any]() as stack:

        async def create(
            identity: StreamIdentity = StreamIdentity.GUID,
            tenancy: TenancyStyle = TenancyStyle.SINGLE,
            lifecycle: ProjectionLifecycle = ProjectionLifecycle.ASYNC,
            conninfo: str | None = None,
        ) -> World:
            options = StoreOptions(stream_identity=identity, tenancy=tenancy, auto_create=AutoCreate.CREATE_ONLY)
            conninfo = conninfo or marten_databases.new(options)
            projection = GuidCounting() if identity is StreamIdentity.GUID else KeyedCounting()
            store = DocumentStore(conninfo, options)
            store.projections.add(projection, lifecycle)
            tenant = "red" if tenancy is TenancyStyle.CONJOINED else None
            return World(conninfo, await stack.enter_async_context(store), projection, tenant)

        yield create


async def park_one(world: World, daemon: ProjectionDaemon) -> tuple[StreamId, StreamId]:
    """One stream with a good document that then fails, and another that goes on."""
    parked, bystander = world.new_id(), world.new_id()
    await world.append(parked, Ticked(), Ticked())
    await world.append(bystander, Ticked())
    await daemon.catch_up()
    world.poisoned.add(parked)
    await world.append(parked, Ticked(), Poisoned(), Ticked())
    await world.append(bystander, Ticked())
    await daemon.catch_up()
    return parked, bystander


@pytest.mark.compliance(
    "ProjectionCoordinatorCompliance.the_hosted_daemon_logs_a_parked_identity_through_the_hosts_logging",
)
@pytest.mark.baseline(
    "EventSourcingTests.parking_failing_identities.the_parked_count_is_written_with_the_heartbeat_and_read_back",
)
@ports("a_failing_identity_parks_and_a_replay_unparks_it", "the_shard_reports_how_many_identities_it_holds_parked")
@pytest.mark.parametrize("identity", StreamIdentity)
async def test_parking_and_replaying(
    new_world: NewWorld, identity: StreamIdentity, caplog: pytest.LogCaptureFixture
) -> None:
    world: World = await new_world(identity)
    daemon = world.store.projection_daemon(QUICK)
    parked, bystander = await park_one(world, daemon)

    [row] = await daemon.parked_identities(world.model)
    assert (row.projection_name, row.tenant_id, row.identity) == (world.model.__name__, "*DEFAULT*", parked)
    assert (row.first_failing_sequence, row.resume_after) == (5, 3)
    assert f"failed for {parked} at event 5. The document is parked" in caplog.text
    assert (row.failure_category, row.event_type) == ("ApplyEvent", "poisoned")
    assert (row.exception_type, row.exception_message) == ("builtins.ValueError", f"{parked} is poisoned")
    count = "select parked_count from mt_event_progression where name like '%%:All'"
    assert world.execute(count) == [(1,)]
    assert (await world.load(parked)).sequences == [1, 2]
    assert (await world.load(bystander)).sequences == [3, 7]

    await world.append(parked, Ticked())
    await daemon.catch_up()
    assert (await world.load(parked)).sequences == [1, 2]

    world.poisoned.clear()
    result = await daemon.replay_parked_identity(world.model, parked)
    assert (result.identity, result.outcome, result.error) == (parked, ParkedOutcome.REPLAYED, None)
    replayed = await world.load(parked)
    assert (replayed.sequences, replayed.version) == ([1, 2, 4, 5, 6, 8], 6)
    assert await daemon.parked_identities() == []
    assert world.execute(count) == [(0,)]
    assert (await daemon.replay_parked_identity(world.model, parked)).outcome is ParkedOutcome.NOT_PARKED

    await world.append(parked, Ticked())
    await daemon.catch_up()
    assert (await world.load(parked)).sequences == [1, 2, 4, 5, 6, 8, 9]


@ports("a_replay_that_fails_again_leaves_the_identity_parked_with_the_new_error")
async def test_a_replay_that_fails(new_world: NewWorld) -> None:
    world: World = await new_world()
    async with world.store.projection_daemon(QUICK) as daemon:
        parked, bystander = await park_one(world, world.store.projection_daemon(QUICK))
        result = await daemon.replay_parked_identity(GuidCounting, parked)
        assert result.outcome is ParkedOutcome.FAILED_AGAIN
        assert isinstance(result.error, ValueError)
        [row] = await daemon.parked_identities()
        assert (row.replay_attempts, row.last_attempt_error) == (1, f"{parked} is poisoned")
        assert row.last_attempt_at is not None
        assert (await world.load(parked)).sequences == [1, 2]

        await world.append(bystander, Ticked())
        await world.wait()
        assert (await world.load(bystander)).sequences == [3, 7, 8]
        assert daemon.failures == {}


@ports("a_discard_dead_letters_what_still_fails_applies_the_rest_and_unparks")
@pytest.mark.parametrize("last", [False, True])
async def test_discarding(new_world: NewWorld, last: bool) -> None:
    world: World = await new_world()
    daemon = world.store.projection_daemon(QUICK)
    parked, _ = await park_one(world, daemon)
    if last:
        await world.append(parked, Poisoned())
        await daemon.catch_up()
    result = await daemon.discard_parked_identity("Counter", parked)
    assert result.outcome is ParkedOutcome.DISCARDED
    counter = await world.load(parked)
    assert (counter.sequences, counter.version) == ([1, 2, 4, 6], 5)
    assert await daemon.parked_identities() == []
    letters = sorted(await world.letters(), key=lambda letter: letter.event_sequence)
    assert [(letter.event_sequence, letter.projection_name) for letter in letters] == [
        (5, "Counter"),
        *([(8, "Counter")] if last else []),
    ]

    async with world.store.query_session() as session:
        if last:  # As in .NET, the document does not cover an event that was dropped at the end.
            with pytest.raises(ValueError, match="poisoned"):
                await session.events.fetch_latest(Counter, parked)
        else:
            assert await session.events.fetch_latest(Counter, parked) == counter
    await world.append(parked, Ticked())
    await daemon.catch_up()
    assert (await world.load(parked)).sequences == [1, 2, 4, 6, 9 if last else 8]


async def test_a_document_that_fails_at_once(new_world: NewWorld) -> None:
    """There is nothing to keep, and nothing left if all its events are dropped."""
    world: World = await new_world()
    daemon = world.store.projection_daemon(QUICK)
    stream = world.new_id()
    world.poisoned.add(stream)
    await world.append(stream, Poisoned())
    await daemon.catch_up()
    [row] = await daemon.parked_identities(tenant="*DEFAULT*")
    assert row.resume_after == 0
    assert await daemon.parked_identities(tenant="other") == []
    assert (await daemon.discard_parked_identity(Counter, stream)).outcome is ParkedOutcome.DISCARDED
    async with world.store.query_session() as session:
        assert await session.load(Counter, stream) is None


@ports("nothing_is_lost_or_applied_twice_across_park_and_replay_during_appends")
async def test_replaying_during_appends(new_world: NewWorld) -> None:
    world: World = await new_world()
    async with world.store.projection_daemon(QUICK) as daemon:
        parked, bystander = await park_one(world, world.store.projection_daemon(QUICK))

        async def write() -> None:
            for _ in range(30):
                await world.append(parked, Ticked())
                await world.append(bystander, Ticked(), Ticked())

        async def replay() -> None:
            await asyncio.sleep(0.05)
            world.poisoned.clear()
            assert (await daemon.replay_parked_identity(Counter, parked)).outcome is ParkedOutcome.REPLAYED

        await asyncio.gather(write(), replay())
        await world.wait()
        for stream in (parked, bystander):
            assert (await world.load(stream)).sequences == await world.sequences(stream)


@ports("replaying_all_and_the_oldest_unparks_in_parked_order")
async def test_replaying_several(new_world: NewWorld) -> None:
    world: World = await new_world()
    daemon = world.store.projection_daemon(QUICK)
    streams = [world.new_id() for _ in range(3)]
    for stream in streams:
        world.poisoned.add(stream)
        await world.append(stream, Poisoned())
        await daemon.catch_up()
    world.poisoned.clear()
    first = await daemon.replay_parked_identities(Counter, oldest=1)
    rest = await daemon.replay_parked_identities(Counter)
    assert [result.identity for result in first] == streams[:1]
    assert [result.identity for result in rest] == streams[1:]
    assert {result.outcome for result in rest} == {ParkedOutcome.REPLAYED}
    assert await daemon.parked_identities() == []


@ports(
    "a_durable_request_is_run_by_the_shard_on_its_heartbeat",
    "parked_identities_and_a_pending_request_survive_a_restart",
)
@pytest.mark.baseline("EventSourcingTests.parking_failing_identities.a_durable_request_from_any_process_marks_the_rows")
async def test_asking_another_process(new_world: NewWorld) -> None:
    world: World = await new_world()
    daemon = world.store.projection_daemon(QUICK)
    parked, _ = await park_one(world, daemon)
    options = replace(QUICK, mode=DaemonMode.HOT_COLD)

    # Another process has the lock, but does not look for requests.
    with psycopg.connect(world.conninfo, autocommit=True) as other:
        other.execute("select pg_advisory_lock(%s)", (lock_id_for("public", "Counter:All", 4444),))
        result = await daemon.replay_parked_identity(Counter, parked)
        assert result.outcome is ParkedOutcome.REQUESTED
        assert (await daemon.parked_identities())[0].requested_action is not None

    # It fails, so the request is done.
    async def settled(condition: Callable[[list[ParkedIdentity]], bool]) -> None:
        async with asyncio.timeout(SOON.total_seconds()):
            while not condition(await daemon.parked_identities()):  # noqa: ASYNC110
                await asyncio.sleep(0.02)

    async with world.store.projection_daemon(options) as running:
        await settled(lambda rows: rows[0].requested_action is None and rows[0].replay_attempts == 1)
        world.poisoned.clear()
        assert (await daemon.replay_parked_identity(Counter, parked)).outcome is ParkedOutcome.REQUESTED
        await settled(lambda rows: not rows)
        assert (await world.load(parked)).sequences == await world.sequences(parked)
        # The daemon that has the lock does it itself.
        world.poisoned.add(parked)
        await world.append(parked, Poisoned())
        await world.wait()
        assert (await running.replay_parked_identity(Counter, parked)).outcome is ParkedOutcome.FAILED_AGAIN


@pytest.mark.compliance(
    "ProjectionCoordinatorCompliance.a_daemon_built_for_a_database_the_way_wolverine_does_logs_through_the_hosts_logging",
)
@ports("passing_the_cap_pauses_the_shard_and_keeps_the_parks")
async def test_parking_too_many(new_world: NewWorld, caplog: pytest.LogCaptureFixture) -> None:
    world: World = await new_world()
    first, second = world.new_id(), world.new_id()
    world.poisoned |= {first, second}
    await world.append(first, Poisoned())
    async with world.store.projection_daemon(replace(QUICK, max_parked=1)) as daemon:
        await world.wait()
        await world.append(second, Poisoned())
        async with asyncio.timeout(SOON.total_seconds()):
            while not daemon.failures:  # noqa: ASYNC110
                await asyncio.sleep(0.01)
        error = daemon.failures["Counter"]
        assert isinstance(error, ParkedLimitReachedError)
        assert isinstance(error.__cause__, ValueError)
        assert [row.identity for row in await daemon.parked_identities()] == [first]
    assert f"failed for {first} at event" in caplog.text
    assert "Counter:All failed. It will be tried again" in caplog.text


@ports("a_batch_that_would_park_most_of_its_identities_pauses_instead")
@pytest.mark.parametrize(("failing", "trips"), [(3, True), (2, False)])
async def test_a_projection_that_fails_for_most(new_world: NewWorld, failing: int, trips: bool) -> None:
    world: World = await new_world()
    streams = [world.new_id() for _ in range(5 if trips else 4)]
    world.poisoned.update(streams[:failing])
    async with world.store.lightweight_session() as session:
        for stream in streams:
            session.events.append(stream, Ticked(), Poisoned())
        await session.save_changes()
    daemon = world.store.projection_daemon(replace(QUICK, parked_trip_minimum=2))
    if trips:
        with pytest.raises(ParkedLimitReachedError, match="3 of 5 documents"):
            await daemon.catch_up()
    else:
        await daemon.catch_up()
    assert len(await daemon.parked_identities()) == (0 if trips else failing)


def caused(cause: Exception) -> Exception:
    error = RuntimeError("cannot look this up")
    error.__cause__ = cause
    return error


@pytest.mark.baseline(
    "DaemonTests.database_errors_in_projection_code"
    ".a_pool_timeout_or_connection_failure_stays_transient_and_is_not_dead_lettered",
    "DaemonTests.database_errors_in_projection_code"
    ".an_undefined_column_in_projection_code_pauses_the_shard_naming_the_event_without_dead_lettering",
)
@pytest.mark.compliance("TransientBatchBuildCompliance.a_transient_failure_while_building_a_batch_is_built_again")
@pytest.mark.compliance(
    "TransientBatchBuildCompliance.a_transient_failure_that_outlasts_the_pipeline_pauses_the_shard_as_transient",
    "TransientBatchBuildCompliance.a_permanent_database_error_from_projection_code_pauses_the_shard_naming_the_event",
)
@pytest.mark.parametrize(
    "error",
    [
        psycopg.OperationalError("connection lost"),
        psycopg.errors.UndefinedColumn("no such column"),
        ConnectionResetError("gone"),
        TimeoutError(),
        caused(psycopg.OperationalError("connection lost")),
        ExceptionGroup("several", [ValueError(), TimeoutError()]),
    ],
    ids=["database", "query", "network", "timeout", "cause", "group"],
)
async def test_trouble_elsewhere_parks_nothing(new_world: NewWorld, error: Exception) -> None:
    """It would concern the other documents too, so the projection waits and tries again."""
    world: World = await new_world()
    failing, bystander = world.new_id(), world.new_id()
    world.poisoned.add(failing)
    world.projection.error = error
    await world.append(bystander, Ticked())
    await world.append(failing, Poisoned())
    async with asyncio.timeout(20), world.store.projection_daemon(QUICK) as daemon:
        while not daemon.failures:  # noqa: ASYNC110
            await asyncio.sleep(0.01)
        assert daemon.failures == {world.projection.name: error}
        [status] = await world.store.projection_statuses()
        assert status.state is ShardState.PAUSED
        blamed = blamed_event(error)
        assert blamed is not None
        assert blamed.stream_id == failing
        world.poisoned.clear()
        await world.wait()
        assert daemon.failures == {}
        assert await daemon.parked_identities() == []
    assert await world.letters() == []
    for stream in (failing, bystander):
        assert (await world.load(stream)).sequences == await world.sequences(stream)


class Total(BaseModel):
    id: str
    ticks: int = 0


class Totals(MultiStreamProjection[Total]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Ticked, lambda _: "all")
        self.identity(Poisoned, lambda _: "all")

    @applies
    def on_event(self, event: Ticked | Poisoned, total: Total) -> None:
        if isinstance(event, Poisoned):
            raise ValueError("poisoned")  # noqa: TRY004
        total.ticks += 1


@ports("a_multi_stream_projection_that_cannot_find_one_identity_pauses_instead")
async def test_a_projection_of_many_streams_waits(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY)
    store = DocumentStore(marten_databases.new(options), options)
    store.projections.add(Totals(), ProjectionLifecycle.ASYNC)
    async with store, store.lightweight_session() as session:
        session.events.append(uuid4(), Ticked(), Poisoned())
        await session.save_changes()
        daemon = store.projection_daemon(QUICK)
        with pytest.raises(ValueError, match="poisoned"):
            await daemon.catch_up()
        assert await daemon.parked_identities() == []
        assert await session.query(Total).to_list() == []


@pytest.mark.compliance("TransientBatchBuildCompliance.a_failure_that_is_not_transient_is_not_built_again")
async def test_a_mistake_is_not_repeated(new_world: NewWorld) -> None:
    world: World = await new_world()
    world.poisoned.add(stream := world.new_id())
    await world.append(stream, Poisoned())
    await (daemon := world.store.projection_daemon(QUICK)).catch_up()
    assert len(await daemon.parked_identities()) == 1
    assert world.projection.attempts == 1


@ports("a_full_rebuild_clears_the_parked_rows", "a_full_rebuild_never_parks")
async def test_rebuilding(new_world: NewWorld) -> None:
    world: World = await new_world()
    daemon = world.store.projection_daemon(QUICK)
    parked, bystander = await park_one(world, daemon)
    # As it fails, everything stays as it was. In .NET, nothing would be left.
    with pytest.raises(ValueError, match="poisoned"):
        await daemon.rebuild(Counter)
    assert len(await daemon.parked_identities()) == 1
    assert (await world.load(parked)).sequences == [1, 2]

    world.poisoned.clear()
    await daemon.rebuild(Counter)
    assert await daemon.parked_identities() == []
    for stream in (parked, bystander):
        assert (await world.load(stream)).sequences == await world.sequences(stream)


@ports("fetching_for_writing_and_fetching_latest_see_the_right_aggregate_around_a_park")
async def test_fetching_a_parked_aggregate(new_world: NewWorld) -> None:
    world: World = await new_world()
    daemon = world.store.projection_daemon(QUICK)
    parked, _ = await park_one(world, daemon)

    async def fetch() -> list[list[int]]:
        async with world.store.lightweight_session() as session:
            writing = (await session.events.fetch_for_writing(Counter, parked)).aggregate
            latest = await session.events.fetch_latest(Counter, parked)
            assert writing is not None
            assert latest is not None
            return [writing.sequences, latest.sequences]

    with pytest.raises(ValueError, match="poisoned"):
        await fetch()
    world.poisoned.clear()
    expected = await world.sequences(parked)
    assert await fetch() == [expected] * 2
    assert (await world.load(parked)).sequences == [1, 2]
    await daemon.replay_parked_identity(Counter, parked)
    assert await fetch() == [expected] * 2


@ports("an_unreadable_event_parks_its_stream_and_a_discard_dead_letters_it")
async def test_an_event_that_cannot_be_read(new_world: NewWorld) -> None:
    class Weighed(BaseModel):
        weight: int

    class Scale(BaseModel):
        id: UUID
        weights: list[int] = []

        @applies
        def on_weighed(self, event: Weighed) -> None:
            self.weights.append(event.weight)

    world: World = await new_world()
    world.store.projections.snapshot(Scale, SnapshotLifecycle.ASYNC)
    stream, other = uuid4(), uuid4()
    await world.append(stream, *[Weighed(weight=weight) for weight in (1, 2, 3)])
    await world.append(other, Weighed(weight=4))
    world.execute("""update mt_events set data = '{"Weight": "heavy"}' where seq_id in (2, 3)""")

    with pytest.raises(SerializationError):
        await world.store.projection_daemon(replace(QUICK, park_failures=False)).catch_up()
    daemon = world.store.projection_daemon(QUICK)
    await daemon.catch_up()
    [row] = await daemon.parked_identities()
    assert (row.identity, row.first_failing_sequence, row.failure_category) == (stream, 2, "EventSerialization")
    assert (await daemon.replay_parked_identity(Scale, stream)).outcome is ParkedOutcome.FAILED_AGAIN
    assert (await daemon.discard_parked_identity(Scale, stream)).outcome is ParkedOutcome.DISCARDED
    async with world.store.query_session() as session:
        scales = {scale.id: scale.weights for scale in await session.query(Scale).to_list()}
    assert scales == {stream: [1], other: [4]}
    assert sorted(letter.event_sequence for letter in await world.letters()) == [2, 3]


@ports("an_inline_projection_never_parks")
async def test_an_inline_projection(new_world: NewWorld) -> None:
    world: World = await new_world(lifecycle=ProjectionLifecycle.INLINE)
    stream = uuid4()
    world.poisoned.add(stream)
    with pytest.raises(ValueError, match="poisoned"):
        await world.append(stream, Poisoned())
    daemon = world.store.projection_daemon(QUICK)
    assert await daemon.parked_identities() == []
    with pytest.raises(ConfigurationError, match="never parks"):
        await daemon.replay_parked_identity(Counter, stream)


@ports("parking_one_tenants_identity_leaves_another_tenants_alone")
async def test_tenants(new_world: NewWorld) -> None:
    world: World = await new_world(tenancy=TenancyStyle.CONJOINED)
    daemon = world.store.projection_daemon(QUICK)
    stream = uuid4()
    for tenant in ("red", "blue"):
        await world.append(stream, Ticked(), tenant=tenant)
    await daemon.catch_up()
    world.poisoned.add(stream)
    await world.append(stream, Poisoned(), Ticked(), tenant="red")
    await daemon.catch_up()
    world.poisoned.clear()
    await world.append(stream, Ticked(), tenant="blue")
    await daemon.catch_up()

    [row] = await daemon.parked_identities()
    assert row.tenant_id == "red"
    assert (await world.load(stream, "red")).sequences == [1]
    assert (await world.load(stream, "blue")).sequences == [2, 5]
    assert (await daemon.replay_parked_identity(Counter, stream)).outcome is ParkedOutcome.NOT_PARKED
    [result] = await daemon.replay_parked_identities(Counter, tenant="red")
    assert result.outcome is ParkedOutcome.REPLAYED
    assert (await world.load(stream, "red")).sequences == [1, 3, 4]
    assert (await world.load(stream, "blue")).sequences == [2, 5]


async def test_the_wrong_kind_of_id(new_world: NewWorld) -> None:
    world: World = await new_world()
    with pytest.raises(ConfigurationError, match="not an id"):
        await world.store.projection_daemon(QUICK).replay_parked_identity(Counter, "text")
