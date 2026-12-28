"""What the daemon says about delays, mistakes and progress, and what its sessions can do. From ``DaemonTests``."""

import re
from collections.abc import Callable
from datetime import timedelta
from typing import Any, cast, override
from uuid import UUID, uuid4

import psycopg.sql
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
    EventRange,
    MultiStreamProjection,
    ProjectionLifecycle,
    ProjectionsBehindError,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    Subscription,
    SubscriptionController,
    SubscriptionSession,
    TenancyStyle,
    applies,
    projects,
)
from pymarten.testing import ProjectionScenario
from tests.database import MartenDatabases

QUICK = DaemonOptions(fast_polling=timedelta(milliseconds=10), slow_polling=timedelta(milliseconds=50))
SOON = timedelta(seconds=30)
ASYNC, INLINE = ProjectionLifecycle.ASYNC, ProjectionLifecycle.INLINE
SCENARIOS = "DaemonTests.event_projection_scenario_tests"
INACTIVE = "DaemonTests.progression_regressions"

type MakeStore = Callable[..., DocumentStore]


class Packed(BaseModel):
    items: int = 1


class Renamed(BaseModel):
    name: str


class Cancelled(BaseModel):
    pass


class Shipment(BaseModel):
    id: UUID
    items: int = 0

    @applies
    def on_packed(self, event: Packed) -> None:
        self.items += event.items

    def should_delete(self, _: Cancelled) -> bool:
        return True


class Named(BaseModel):
    id: UUID
    name: str = ""


class Names(EventProjection):
    tracks_documents = True

    @projects
    async def on_packed(self, event: Event[Packed], session: DocumentSession) -> None:
        session.store(Named(id=cast("UUID", event.stream_id), name="new"))

    @projects
    async def on_renamed(self, event: Event[Renamed], session: DocumentSession) -> None:
        found = await session.load(Named, cast("UUID", event.stream_id))
        assert found is not None
        found.name += event.data.name
        session.store(found)


@pytest.fixture
def make(marten_databases: MartenDatabases) -> MakeStore:
    conninfo = marten_databases.empty()

    def make_store(**options: Any) -> DocumentStore:  # noqa: ANN401
        settings: dict[str, Any] = {"schema": f"diagnosed_{uuid4().hex}", "auto_create": AutoCreate.CREATE_OR_UPDATE}
        return DocumentStore(conninfo, StoreOptions(**settings | options))

    return make_store


async def append(store: DocumentStore, *events: BaseModel, tenant: str | None = None) -> UUID:
    stream = uuid4()
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream, *events)
        await session.save_changes()
    return stream


@pytest.mark.baseline(
    "DaemonTests.catch_up_timeout_diagnostics.a_read_after_a_daemon_that_never_ran_names_the_shard_behind",
    "DaemonTests.daemon_context_catch_up_timeout_diagnostics.waiting_on_a_shard_that_never_starts_names_where_every_shard_stood",
)
async def test_waiting_for_nothing(make: MakeStore) -> None:
    store = make()
    store.projections.snapshot(Shipment, SnapshotLifecycle.ASYNC)
    async with store:
        await append(store, Packed(), Packed())
        with pytest.raises(ProjectionsBehindError) as caught:
            await store.wait_for_non_stale_projection_data(timedelta(milliseconds=200))
        assert "Shipment:All" in str(caught.value)
        assert re.search(r"\b0\b", str(caught.value))
        assert re.search(r"\b2\b", str(caught.value))


@pytest.mark.baseline(
    "DaemonTests.async_daemon_specifications.an_async_projection_deletes_the_read_model_its_stream_cancels",
    "DaemonTests.async_daemon_specifications.an_async_projection_catches_up_with_an_appended_event",
)
async def test_a_document_that_goes(make: MakeStore) -> None:
    store = make()
    store.projections.snapshot(Shipment, SnapshotLifecycle.ASYNC)
    async with store, ProjectionScenario(store) as scenario:
        stream = await scenario.start_stream(None, Packed(items=2))
        await scenario.append(stream, Packed(items=3))
        assert await scenario.load(Shipment, stream) == Shipment(id=cast("UUID", stream), items=5)
        await scenario.append(stream, Cancelled())
        assert await scenario.load(Shipment, stream) is None


@pytest.mark.baseline(
    f"{SCENARIOS}.sad_path_test_with_inline_projection",
    f"{SCENARIOS}.sad_path_test_with_inline_projection_async",
    f"{SCENARIOS}.sad_path_test_with_inline_projection_with_document_assertion",
    f"{SCENARIOS}.sad_path_test_with_inline_projection_with_document_assertion_async",
    "DaemonTests.projection_scenario_quality_tests.failed_assertions_surface_as_typed_assertion_exceptions",
)
async def test_a_scenario_that_fails(make: MakeStore) -> None:
    """The assertions are those of Python."""
    store = make()
    store.projections.add(Names(), INLINE)
    async with store:
        scenario = ProjectionScenario(store)

        async def fail() -> None:
            async with scenario:
                stream = await scenario.start_stream(None, Packed())
                assert await scenario.load(Named, stream) is None

        with pytest.raises(AssertionError):
            await fail()
        with pytest.raises(ConfigurationError, match="async with"):
            await scenario.append(uuid4(), Packed())


@pytest.mark.baseline(f"{INACTIVE}.lagging_non_shard_rows_do_not_hold_the_wait_open")
async def test_rows_of_others_in_the_progress(make: MakeStore) -> None:
    store = make()
    store.projections.snapshot(Shipment, SnapshotLifecycle.ASYNC)
    async with store:
        await append(store, Packed())
        async with store.lightweight_session() as session:
            table = psycopg.sql.Identifier(store.options.schema, "mt_event_progression")
            session.queue_sql(t"insert into {table:i} (name, last_seq_id) values ('Forgotten:All', 0), ('Lagging', 0)")
            await session.save_changes()
        async with store.projection_daemon(QUICK):
            await store.wait_for_non_stale_projection_data(SOON)


@pytest.mark.baseline(
    f"{INACTIVE}.every_diagnostic_read_answers_nothing_rather_than_throwing",
    f"{INACTIVE}.it_reads_no_progression_rows_instead_of_querying_a_table_it_does_not_manage",
    f"{INACTIVE}.it_reports_no_projection_dead_letters",
    "DaemonTests.projection_progression_operations.fetch_progress_does_not_exist_returns_0",
)
async def test_reading_progress_without_events(make: MakeStore) -> None:
    store = make()
    store.projections.snapshot(Shipment, SnapshotLifecycle.ASYNC)
    async with store:
        assert await store.projection_progress() == []
        assert await store.progress_of(Shipment) is None
        assert await store.progress_of("Fake") is None
        assert await store.fetch_projection_floor(Shipment) is None
        [status] = await store.projection_statuses()
        assert (status.processed_sequence, status.event_store_sequence) == (0, 0)


@pytest.mark.baseline(
    "DaemonTests.using_custom_projection_that_depends_on_identity_map_behavior.rebuild_with_follow_up_operations_should_work"
)
@pytest.mark.parametrize("lifecycle", [INLINE, ASYNC])
async def test_a_projection_that_loads_what_it_stored(make: MakeStore, lifecycle: ProjectionLifecycle) -> None:
    store = make()
    store.projections.add(Names(), lifecycle)
    async with store:
        streams = [await append(store, Packed(), Renamed(name="a"), Renamed(name="b")) for _ in range(3)]
        for step in ("catch_up", "rebuild"):
            daemon = store.projection_daemon(QUICK)
            await (daemon.rebuild(Names) if step == "rebuild" else daemon.catch_up())
            async with store.query_session() as session:
                assert await session.load_many(Named, streams) == [Named(id=each, name="newab") for each in streams]


async def test_tracking_ends_with_the_projection(make: MakeStore) -> None:
    """Others see what is stored, and tenants have documents of their own."""
    seen: list[str | None] = []

    class Later(EventProjection):
        @projects
        async def on_renamed(self, event: Event[Renamed], session: DocumentSession) -> None:
            stream = cast("UUID", event.stream_id)
            found = await session.load(Named, stream)
            seen.append(found.name if found else None)
            session.store(Named(id=stream, name="other"))
            assert await session.load(Named, stream) == found

    store = make(tenancy=TenancyStyle.CONJOINED)
    store.projections.add(Names(), INLINE)
    store.projections.add(Later(), INLINE)
    stream = uuid4()
    async with store:
        async with store.lightweight_session(tenant="a") as session:
            session.events.append(stream, Packed(), Renamed(name="a"))
            session.for_tenant("b").events.append(stream, Packed(), Renamed(name="b"), Renamed(name="b"))
            await session.save_changes()
        assert seen == ["newa", "newbb", "newbb"]


class Echo(Subscription):
    event_types = (Packed,)

    @override
    async def process_events(
        self, page: EventRange, controller: SubscriptionController, session: SubscriptionSession
    ) -> None:
        for event in page.events:
            session.for_tenant(event.tenant_id).events.append(uuid4(), Renamed(name="echo"))


@pytest.mark.baseline(
    "DaemonTests.using_for_tenant_with_side_effects_and_subscriptions.try_to_append_with_for_tenant_in_projection"
)
async def test_appending_for_the_tenant_of_an_event(make: MakeStore) -> None:
    store = make(tenancy=TenancyStyle.CONJOINED)
    store.projections.subscribe(Echo())
    async with store:
        await append(store, Packed(), Packed(), tenant="green")
        await append(store, Packed(), tenant="blue")
        async with store.projection_daemon(QUICK):
            await store.wait_for_non_stale_projection_data(SOON)
        for tenant, count in (("green", 2), ("blue", 1)):
            async with store.query_session(tenant=tenant) as session:
                events = await session.events.query_all_raw_events().to_list()
                assert sum(isinstance(event.data, Renamed) for event in events) == count


@pytest.mark.baseline(
    "DaemonTests.subscription_configuration.validate_on_uniqueness_of_shard_names_with_subscriptions_and_projections"
)
def test_one_name_for_two(make: MakeStore) -> None:
    class Same(SingleStreamProjection[Shipment]):
        name = "Echo"

        @applies
        def on_packed(self, _: Packed, shipment: Shipment) -> None:
            shipment.items += 1

    store = make()
    store.projections.subscribe(Echo())
    with pytest.raises(ConfigurationError, match="Echo"):
        store.projections.add(Same(), ASYNC)


class Total(BaseModel):
    id: str
    count: int = 0


class Totals(MultiStreamProjection[Total]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Packed, lambda event: event.items)  # not a string

    @applies
    def on_packed(self, _: Packed, total: Total) -> None:
        total.count += 1


@pytest.mark.baseline("DaemonTests.async_projection_regressions.blow_up_with_helpful_exception")
@pytest.mark.parametrize("lifecycle", [INLINE, ASYNC])
async def test_groups_by_the_wrong_type(make: MakeStore, lifecycle: ProjectionLifecycle) -> None:
    """What an identity function returns is only known once it runs."""
    store = make()
    store.projections.add(Totals(), lifecycle)

    async def work() -> None:
        await append(store, Packed())
        await store.projection_daemon(QUICK).catch_up(timedelta(seconds=5))

    async with store:
        with pytest.raises(ConfigurationError, match="1 cannot be the id of a Total"):
            await work()
