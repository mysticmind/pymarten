"""New versions of projections, next to those that are deployed.

Ports Marten's ``blue_green_side_effect_gate`` and ``blue_green_deployment_of_aggregates``.
"""

from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from datetime import timedelta
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DaemonOptions,
    DocumentSession,
    DocumentStore,
    Event,
    EventProjection,
    EventSlice,
    ParkedOutcome,
    ProjectionLifecycle,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    applies,
    projects,
)
from tests.database import MartenDatabases

ASYNC = ProjectionLifecycle.ASYNC


class Driven(BaseModel):
    miles: int


class Trip(BaseModel):
    id: UUID
    version: int = 0
    miles: int = 0

    @applies
    def on_driven(self, event: Driven) -> None:
        self.miles += event.miles


class Trips(SingleStreamProjection[Trip]):
    """Notes for which events it has side effects."""

    def __init__(self, version: int = 1, *, gate: bool = True, poisoned: int | None = None) -> None:
        self.version = version
        self.gate_side_effects_behind_prior_version = gate
        self.poisoned = poisoned
        self.seen: list[int] = []

    @applies
    def on_driven(self, event: Event[Driven], trip: Trip) -> None:
        if event.sequence == self.poisoned:
            raise ValueError("poisoned")
        trip.miles += event.data.miles * self.version

    async def raise_side_effects(self, _: DocumentSession, changes: EventSlice[Trip], /) -> None:
        self.seen += [event.sequence for event in changes.events]


class Stop(BaseModel):
    id: UUID


class Stops(EventProjection):
    version = 2

    @projects
    def driven(self, event: Event[Driven]) -> Stop:
        return Stop(id=event.id)


class World:
    def __init__(self, conninfo: str) -> None:
        self.conninfo = conninfo
        self.stream = uuid4()

    @asynccontextmanager
    async def store(self, configure: Callable[[DocumentStore], object]) -> AsyncIterator[DocumentStore]:
        store = DocumentStore(self.conninfo, StoreOptions(auto_create=AutoCreate.CREATE_ONLY))
        configure(store)
        async with store:
            yield store

    async def drive(self, count: int) -> None:
        async with self.store(lambda _: None) as store, store.lightweight_session() as session:
            session.events.append(self.stream, *[Driven(miles=1)] * count)
            await session.save_changes()

    async def catch_up(self, projection: Trips, batch_size: int = 500) -> int:
        """Run a version of the projection, and return the miles in its document."""
        async with self.store(lambda store: store.projections.add(projection, ASYNC)) as store:
            await store.projection_daemon(DaemonOptions(batch_size=batch_size)).catch_up()
            async with store.query_session() as session:
                trip = await session.load(Trip, self.stream)
        return trip.miles if trip else 0

    def progress(self) -> dict[str, int]:
        with psycopg.connect(self.conninfo) as connection:
            query = "select name, last_seq_id from mt_event_progression where name not like 'HighWater%'"
            return dict(connection.execute(query).fetchall())

    def tables(self) -> set[str]:
        with psycopg.connect(self.conninfo) as connection:
            query = "select tablename from pg_tables where tablename like 'mt_doc_%' and tablename not like '%dead%'"
            return {name for (name,) in connection.execute(query).fetchall()}


@pytest.fixture
def world(marten_databases: MartenDatabases) -> World:
    return World(marten_databases.new(StoreOptions()))


async def test_versions_side_by_side(world: World) -> None:
    await world.drive(2)
    assert await world.catch_up(Trips()) == 2
    await world.drive(1)
    assert await world.catch_up(Trips(2)) == 6
    assert await world.catch_up(Trips()) == 3
    assert world.progress() == {"Trip:All": 3, "Trip:V2:All": 3}
    assert world.tables() == {"mt_doc_trip", "mt_doc_trip_2"}


async def test_a_rebuild_leaves_other_versions_alone(world: World) -> None:
    await world.drive(2)
    await world.catch_up(Trips())
    await world.catch_up(Trips(2))
    async with world.store(lambda store: store.projections.add(Trips(2), ASYNC)) as store:
        await store.projection_daemon().rebuild(Trip)
    with psycopg.connect(world.conninfo) as connection:
        for table in ("mt_doc_trip", "mt_doc_trip_2"):
            assert connection.execute(f"select count(*) from {table}".encode()).fetchone() == (1,)  # noqa: S608


@pytest.mark.baseline(
    "DaemonTests.blue_green_side_effect_gate.fresh_deploy_suppresses_side_effects_up_to_the_prior_mark_then_fires_past_it",
    "DaemonTests.blue_green_side_effect_gate.by_default_the_new_version_suppresses_side_effects_over_the_prior_history",
)
@pytest.mark.parametrize("batch_size", [2, 500])
async def test_side_effects_start_where_the_last_version_stopped(world: World, batch_size: int) -> None:
    await world.drive(1)
    await world.catch_up(first := Trips())
    await world.drive(2)
    await world.catch_up(second := Trips(2))
    await world.drive(2)
    await world.catch_up(fourth := Trips(4), batch_size)
    assert (first.seen, second.seen, fourth.seen) == ([1], [2, 3], [4, 5])
    await world.drive(1)
    await world.catch_up(fourth, batch_size)
    assert fourth.seen == [4, 5, 6]
    await world.catch_up(ungated := Trips(5, gate=False))
    assert ungated.seen == [1, 2, 3, 4, 5, 6]


async def test_an_interrupted_start_stays_silent(world: World) -> None:
    await world.drive(4)
    await world.catch_up(Trips())
    projection = Trips(2, poisoned=None)
    async with world.store(lambda store: store.projections.add(projection, ASYNC)) as store:
        daemon = store.projection_daemon(DaemonOptions(batch_size=1))
        load, pages = daemon._load, 0

        async def fail_later(*args: object, **settings: object) -> object:
            nonlocal pages
            pages += 1
            if pages >= 3:  # What was to be loaded in advance is loaded again.
                raise ConnectionError("interrupted")
            return await load(*args, **settings)  # type: ignore[arg-type]

        daemon._load = fail_later  # type: ignore[method-assign, assignment]
        with pytest.raises(ConnectionError):
            await daemon.catch_up()
    assert world.progress()["Trip:V2:All"] == 2
    await world.drive(1)
    assert await world.catch_up(projection) == 10
    assert projection.seen == [5]


async def test_in_the_background(world: World) -> None:
    await world.drive(3)
    await world.catch_up(Trips())
    await world.drive(1)
    projection = Trips(2)
    async with (
        world.store(lambda store: store.projections.add(projection, ASYNC)) as store,
        store.projection_daemon(DaemonOptions(fast_polling=timedelta(milliseconds=20))) as daemon,
    ):
        await store.wait_for_non_stale_projection_data(timedelta(seconds=15))
        assert daemon.running == ["Trip:V2"]
    assert projection.seen == [4]


async def test_each_version_parks_its_own(world: World) -> None:
    """A replay does not repeat the side effects of the previous version either."""
    await world.drive(3)
    await world.catch_up(Trips())
    broken = Trips(2, poisoned=2)
    await world.catch_up(broken)
    await world.drive(1)
    async with world.store(lambda store: store.projections.add(broken, ASYNC)) as store:
        daemon = store.projection_daemon()
        await daemon.catch_up()
        [parked] = await daemon.parked_identities(Trip)
        assert (parked.projection_name, parked.projection_version) == ("Trip", 2)
    async with world.store(lambda store: store.projections.add(Trips(), ASYNC)) as store:
        daemon = store.projection_daemon()
        assert await daemon.parked_identities(Trip) == []
        assert len(await daemon.parked_identities()) == 1
        assert (await daemon.replay_parked_identity(Trip, world.stream)).outcome is ParkedOutcome.NOT_PARKED
        await daemon.catch_up()
        await daemon.rebuild(Trip)
        async with store.query_session() as session:
            assert await session.load(Trip, world.stream) == Trip(id=world.stream, version=4, miles=4)
    with psycopg.connect(world.conninfo) as connection:
        counts = connection.execute("select name, parked_count from mt_event_progression where name like 'Trip%'")
        assert {name: count or 0 for name, count in counts.fetchall()} == {"Trip:All": 0, "Trip:V2:All": 1}
    await world.drive(1)
    fixed = Trips(2)
    async with world.store(lambda store: store.projections.add(fixed, ASYNC)) as store:
        daemon = store.projection_daemon()
        await daemon.catch_up()
        assert (await daemon.replay_parked_identity(Trip, world.stream)).outcome is ParkedOutcome.REPLAYED
        async with store.query_session() as session:
            assert await session.load(Trip, world.stream) == Trip(id=world.stream, version=5, miles=10)
    assert fixed.seen == [5]


async def test_a_composite(world: World) -> None:
    async def run(version: int, trips: Trips, *, gate: bool = True) -> None:
        def configure(store: DocumentStore) -> None:
            composite = store.projections.composite(
                "Travel", version=version, gate_side_effects_behind_prior_version=gate
            )
            composite.add(trips)

        async with world.store(configure) as store:
            await store.projection_daemon().catch_up()

    await world.drive(2)
    await run(1, first := Trips())
    await world.drive(1)
    await run(3, third := Trips())
    await run(4, fourth := Trips(4), gate=False)
    assert (first.seen, third.seen, fourth.seen) == ([1, 2], [3], [1, 2, 3])
    assert world.tables() == {"mt_doc_trip", "mt_doc_trip_3", "mt_doc_trip_4"}
    assert world.progress() == {
        "Travel:All": 2,
        "Trip:All": 2,
        "Travel:V3:All": 3,
        "Trip:V3:All": 3,
        "Travel:V4:All": 3,
        "Trip:V4:All": 3,
    }
    with pytest.raises(ConfigurationError, match="give that the version"):
        await run(3, Trips(2))


async def test_event_projections(world: World) -> None:
    """Their documents may be shared with others, so the tables stay the same, as in .NET."""
    await world.drive(2)
    async with world.store(lambda store: store.projections.add(Stops(), ASYNC)) as store:
        await store.projection_daemon().catch_up()
        async with store.query_session() as session:
            assert await session.query(Stop).count() == 2
    assert world.progress() == {"Stops:V2:All": 2}
    assert world.tables() == {"mt_doc_stop"}


def test_names_of_tables() -> None:
    def table(version: int, alias: str | None = None) -> str:
        store = DocumentStore("", StoreOptions())
        store.projections.snapshot(Trip, SnapshotLifecycle.ASYNC, version=version)
        if alias:
            store.documents.register(Trip, alias=alias)
        return store.documents.mapping_for(Trip).table

    assert table(1) == "mt_doc_trip"
    assert table(3) == "mt_doc_trip_3"
    assert table(2, "Custom_Alias") == "mt_doc_custom_alias_2"
    assert table(2, "trip_2") == "mt_doc_trip_2"
    with pytest.raises(ConfigurationError, match="at least 1"):
        table(0)


async def test_reading_what_is_not_built_yet(world: World) -> None:
    """While a new version catches up, aggregates are complete all the same."""
    await world.drive(2)
    async with (
        world.store(lambda store: store.projections.add(Trips(2), ASYNC)) as store,
        store.lightweight_session() as session,
    ):
        assert await session.query(Trip).count() == 0
        stream = await session.events.fetch_for_writing(Trip, world.stream)
        assert stream.aggregate == Trip(id=world.stream, version=2, miles=4)
