"""Events in a partition for each tenant, where every one has its own sequence, high water mark and progress."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg_pool import AsyncConnectionPool
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    ChangeListener,
    ConcurrencyError,
    ConfigurationError,
    DaemonMode,
    DaemonOptions,
    DeadLetterEvent,
    DocumentStore,
    Event,
    EventNotFoundError,
    EventPosition,
    EventProjection,
    EventRange,
    LateEventDetection,
    ManagedTenantPartitions,
    MultiStreamProjection,
    NaturalKey,
    NewEvent,
    NewStream,
    ProjectionLifecycle,
    SchemaMismatchError,
    SnapshotLifecycle,
    StartFrom,
    StoreOptions,
    StreamAlreadyExistsError,
    StreamIdentity,
    Subscription,
    SubscriptionController,
    SubscriptionSession,
    TagConcurrencyError,
    TagQuery,
    TagStorage,
    TenancyStyle,
    UnknownTenantError,
    Updated,
    applies,
    fields,
    natural_key_source,
    projects,
)
from pymarten.health import HealthStatus, HighWaterCheck, ProjectionLagCheck
from pymarten.liveness import Lifeline
from tests.compliance.tagging import ports
from tests.database import MartenDatabases

SUITE = "TenantPartitionedEvents"
SOON = timedelta(seconds=20)
QUICK = DaemonOptions(
    fast_polling=timedelta(milliseconds=10),
    slow_polling=timedelta(milliseconds=50),
    stale_gap_after=timedelta(milliseconds=200),
    skip_live_gap_after=timedelta(milliseconds=200),
)


def baseline(suite: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"TenantPartitionedEventsTests.{suite}.{name}" for name in names))


class Raised(BaseModel):
    by: int
    group: str = "all"


class Named(BaseModel):
    name: str


class Region(RootModel[str], frozen=True):
    pass


class Code(RootModel[str], frozen=True):
    pass


class Counter(BaseModel):
    id: UUID
    total: int = 0

    @applies
    def raised(self, event: Raised) -> None:
        self.total += event.by


class NamedCounter(Counter):
    id: str  # type: ignore[assignment]


class Badge(BaseModel):
    id: UUID
    code: Annotated[Code | None, NaturalKey()] = None

    @natural_key_source
    @applies
    def named(self, event: Named) -> None:
        self.code = Code(event.name)


class Tally(BaseModel):
    id: str
    total: int = 0


class Tallies(MultiStreamProjection[Tally]):
    def __init__(self) -> None:
        super().__init__()
        self.identity(Raised, lambda event: event.group)

    @applies
    def raised(self, event: Raised, tally: Tally) -> None:
        tally.total += event.by


class Report(BaseModel):
    id: UUID
    total: int = 0


class Reports(EventProjection):
    @projects
    def counted(self, event: Updated[Counter]) -> Report:
        return Report(id=event.entity.id, total=event.entity.total)


class Recorder(Subscription):
    def __init__(self, start_from: StartFrom = Subscription.start_from) -> None:
        self.start_from = start_from
        self.seen: list[tuple[str, int]] = []

    async def process_events(
        self, page: EventRange, _: SubscriptionController, session: SubscriptionSession
    ) -> ChangeListener | None:
        self.seen += [(event.tenant_id, event.sequence) for event in page.events]
        assert {event.tenant_id for event in page.events} <= {session.tenant_id}
        return None


class Database:
    def __init__(self, conninfo: str) -> None:
        self.conninfo = conninfo
        self.schema = f"by_tenant_{uuid4().hex}"

    def store(self, **options: Any) -> DocumentStore:  # noqa: ANN401
        settings: dict[str, Any] = {
            "tenancy": TenancyStyle.CONJOINED,
            "partition_events_by_tenant": True,
            "auto_create": AutoCreate.CREATE_OR_UPDATE,
            **options,
        }
        return DocumentStore(self.conninfo, StoreOptions(schema=self.schema, **settings))

    def execute(self, query: str) -> list[Any]:
        with psycopg.connect(self.conninfo) as connection:
            connection.execute(sql.SQL("set search_path to {}").format(sql.Identifier(self.schema)))
            cursor = connection.execute(query.encode())
            return cursor.fetchall() if cursor.description else []

    def progress(self) -> dict[str, int]:
        return dict(self.execute("select name, last_seq_id from mt_event_progression"))

    def events(self) -> list[tuple[str, int]]:
        return self.execute("select tenant_id, seq_id from mt_events where type <> 'tombstone' order by 1, 2")

    def sequences(self) -> dict[str, int | None]:
        return dict(
            self.execute(
                "select substr(sequencename, 20), last_value from pg_sequences"
                " where schemaname = current_schema and sequencename like 'mt_events_sequence_%'"
            )
        )


@pytest.fixture
def database(marten_databases: MartenDatabases) -> Database:
    return Database(marten_databases.empty())


@pytest.fixture
async def store(database: Database) -> AsyncIterator[DocumentStore]:
    """With two tenants, and a projection of each kind."""
    store = database.store()
    store.projections.snapshot(Counter, SnapshotLifecycle.ASYNC)
    store.projections.add(Tallies(), ProjectionLifecycle.ASYNC)
    async with store:
        await store.storage.add_tenants(["acme", "beta"])
        yield store


async def append(store: DocumentStore, tenant: str, *amounts: int, stream: Any = None) -> Any:  # noqa: ANN401
    stream = stream or uuid4()
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream, *(Raised(by=amount) for amount in amounts))
        await session.save_changes()
    return stream


async def total(store: DocumentStore, tenant: str, stream: Any, model: Any = Counter) -> int | None:  # noqa: ANN401
    async with store.query_session(tenant=tenant) as session:
        found = await session.load(model, stream)
        return found.total if found else None


@ports(
    SUITE,
    "each_tenant_draws_its_own_sequence",
    "a_tenants_sequence_continues_across_saves_and_streams",
    "an_append_for_an_unregistered_tenant_is_refused",
)
@baseline(
    "per_tenant_sequence_independence",
    "per_tenant_sequences_are_created_on_AddMartenManagedTenantsAsync",
    "append_for_unregistered_tenant_raises_clear_error",
)
@baseline(
    "admin_extras_under_partitioning", "AssertDatabaseMatchesConfigurationAsync_reports_no_drift_after_clean_apply"
)
async def test_each_tenant_has_its_own_sequence(database: Database) -> None:
    async with database.store() as store:
        await store.storage.add_tenants(["acme", "Warm"])
        await append(store, "acme", 1, 2, 3)
        await append(store, "Warm", 5)
        await append(store, "acme", 4)
        with pytest.raises(UnknownTenantError, match="'other'"):
            await append(store, "other", 1)
        statistics = await store.fetch_event_store_statistics()
        assert (statistics.event_count, statistics.event_sequence_number) == (5, 4)
    assert database.events() == [("Warm", 1), ("acme", 1), ("acme", 2), ("acme", 3), ("acme", 4)]
    assert database.sequences() == {"acme": 4, "Warm": 1}
    storage = database.store().storage
    await storage.apply_all_configured_changes_to_database()
    await storage.assert_database_matches_configuration()


@baseline(
    "per_tenant_sequence_independence", "per_tenant_sequences_are_created_when_partitions_registered_before_first_apply"
)
@baseline(
    "autocreate_matrix_under_partitioning",
    "permissive_autocreate_values_let_AddMartenManagedTenantsAsync_create_partitions",
    "AutoCreate_None_virgin_schema_admin_call_installs_full_partitioned_append_path",
)
@pytest.mark.parametrize("auto_create", [AutoCreate.NONE, AutoCreate.CREATE_ONLY, AutoCreate.ALL])
async def test_adding_a_tenant_makes_all_that_it_needs(database: Database, auto_create: AutoCreate) -> None:
    await database.store(auto_create=auto_create).storage.add_tenants(["acme"])
    async with database.store(auto_create=auto_create) as store:
        await append(store, "acme", 1)
        await store.storage.add_tenants(["beta", "acme"])
        await append(store, "beta", 1)
        await append(store, "acme", 1)
    assert database.events() == [("acme", 1), ("acme", 2), ("beta", 1)]


@baseline(
    "start_and_append_basics_string",
    "same_stream_id_under_two_tenants_yields_independent_streams",
    "Append_to_existing_stream_continues_version_and_per_tenant_seq",
    "StartStream_duplicate_id_within_tenant_collides",
)
@baseline("Optimistic_concurrency_under_partitioned_events_string", "expected_version_check_is_tenant_isolated")
@pytest.mark.parametrize("identity", StreamIdentity)
async def test_tenants_can_have_a_stream_with_the_same_id(database: Database, identity: StreamIdentity) -> None:
    async with database.store(stream_identity=identity) as store:
        await store.storage.add_tenants(["acme", "beta"])
        stream: Any = uuid4() if identity is StreamIdentity.GUID else "one"
        await append(store, "acme", 1, 2, stream=stream)
        await append(store, "beta", 5, stream=stream)
        async with store.lightweight_session(tenant="beta") as session:
            session.events.start_stream(stream, Raised(by=1))
            with pytest.raises(StreamAlreadyExistsError):
                await session.save_changes()
        model: Any = Counter if identity is StreamIdentity.GUID else NamedCounter
        async with store.lightweight_session(tenant="beta") as session:
            # The other tenant has two events there.
            with pytest.raises(ConcurrencyError):
                await session.events.fetch_for_writing(model, stream, expected_version=2)
            writing = await session.events.fetch_for_writing(model, stream, expected_version=1)
            writing.append(Raised(by=6))
            await session.save_changes()
            assert [event.data.by for event in await session.events.fetch_stream(stream)] == [5, 6]


@baseline("seq_id_gap_after_failed_batch", "per_tenant_seq_id_is_monotonic_with_gaps_pin")
async def test_a_failed_save_fills_the_numbers_of_the_tenant(store: DocumentStore, database: Database) -> None:
    stream = await append(store, "acme", 1)
    async with store.lightweight_session(tenant="acme") as session:
        session.events.append(uuid4(), Raised(by=1), Raised(by=1))
        session.events.start_stream(stream, Raised(by=1))
        with pytest.raises(StreamAlreadyExistsError):
            await session.save_changes()
    await append(store, "acme", 1)
    async with store.projection_daemon(replace(QUICK, stale_gap_after=timedelta(hours=1))):
        await store.wait_for_non_stale_projection_data(SOON)
    last = database.events()[-1][1]
    assert database.sequences()["beta"] is None
    assert database.progress()["HighWaterMark:acme"] == last > 2


@ports(
    SUITE,
    "a_partitioned_store_distributes_its_agents_per_tenant",
    "the_head_sequence_is_read_per_tenant",
    "the_running_daemon_catches_every_tenant_up_on_its_own_progress",
)
@baseline("Bug_4717_per_tenant_progression", "daemon_persists_per_tenant_progression_for_standalone_and_composite")
@baseline("Bug_4679_catch_up_per_tenant_23505", "force_catch_up_across_multiple_tenants_does_not_throw_23505")
@pytest.mark.parametrize("running", [True, False])
async def test_the_daemon_runs_for_each_tenant(store: DocumentStore, database: Database, running: bool) -> None:
    first, second = await append(store, "acme", 1, 2, 3), await append(store, "beta", 10)
    if running:
        async with store.projection_daemon(QUICK):
            await store.wait_for_non_stale_projection_data(SOON)
            statuses = await store.projection_statuses()
        described = {(x.name, x.tenant_id, x.processed_sequence, x.event_store_sequence) for x in statuses}
        assert described == {
            (name, *rest) for name in ("Counter", "Tally") for rest in (("acme", 3, 3), ("beta", 1, 1))
        }
    else:
        await store.projection_daemon().catch_up()
    assert (await total(store, "acme", first), await total(store, "beta", second)) == (6, 10)
    assert (await total(store, "acme", "all", Tally), await total(store, "beta", "all", Tally)) == (6, 10)
    names = ("Counter:All", "Tally:All", "HighWaterMark")
    assert {f"{name}:{tenant}": last for name in names for tenant, last in (("acme", 3), ("beta", 1))}.items() <= (
        database.progress().items()
    )


@ports(SUITE, "conjoined_tenancy_alone_does_not_distribute_agents_per_tenant")
@ports("HighWaterAdvance", "a_named_tenant_is_refused_where_the_database_keeps_one_mark")
async def test_without_partitions_tenants_share_their_progress(database: Database) -> None:
    store = database.store(partition_events_by_tenant=False)
    store.projections.snapshot(Counter, SnapshotLifecycle.ASYNC)
    async with store:
        await append(store, "acme", 1)
        await append(store, "beta", 1)
        await store.projection_daemon().catch_up()
        assert [each.tenant_id for each in await store.projection_statuses()] == [None]
        with pytest.raises(ConfigurationError, match="partition_events_by_tenant"):
            await store.projection_daemon().rebuild(Counter, tenant="acme")
        with pytest.raises(ConfigurationError, match="partition_events_by_tenant"):
            await store.preview_high_water_advance(tenant="acme")
    assert database.progress() == {"Counter:All": 2, "HighWaterMark": 2}


@ports(
    SUITE,
    "rebuilding_a_projection_for_one_tenant_projects_only_that_tenant",
    "rebuilding_for_a_tenant_with_no_events_does_nothing",
    "a_tenant_rebuild_records_that_tenants_own_progress",
    "deleting_one_tenants_projection_progress_leaves_the_other_tenant_alone",
)
@baseline(
    "Bug_4596_partition_race_and_MT002_rebuild",
    "RebuildProjectionAsync_for_unregistered_tenant_is_empty_noop_NOT_MT002",
)
async def test_one_tenant_can_be_rebuilt(store: DocumentStore, database: Database) -> None:
    await store.storage.add_tenants(["empty"])
    first, second = await append(store, "acme", 1, 2), await append(store, "beta", 10, 20, 30)
    daemon = store.projection_daemon()
    await daemon.catch_up()
    database.execute("update mt_doc_counter set data = jsonb_set(data, '{Total}', '99')")
    await append(store, "acme", 4, stream=first)

    await daemon.rebuild(Counter, tenant="acme")
    await daemon.rebuild(Counter, tenant="empty")
    await daemon.rebuild(Counter, tenant="nobody")
    assert (await total(store, "acme", first), await total(store, "beta", second)) == (7, 99)
    progress = database.progress()
    assert (progress["Counter:All:acme"], progress["Tally:All:acme"], progress["Counter:All:beta"]) == (3, 2, 3)
    assert not [name for name in progress if "nobody" in name]

    await daemon.rebuild_all()
    assert (await total(store, "acme", first), await total(store, "beta", second)) == (7, 60)
    assert (await total(store, "acme", "all", Tally), await total(store, "beta", "all", Tally)) == (7, 60)


async def test_documents_that_tenants_share_are_only_rebuilt_together(database: Database) -> None:
    class Shared(BaseModel):
        id: UUID
        total: int = 0

    class Copies(EventProjection):
        @projects
        def raised(self, event: Event[Raised]) -> Shared:
            return Shared(id=event.id, total=event.data.by)

    store = database.store()
    store.documents.register(Shared, tenancy=TenancyStyle.SINGLE)
    store.projections.add(Copies(), ProjectionLifecycle.ASYNC)
    async with store:
        await store.storage.add_tenants(["acme", "beta"])
        for tenant in ("acme", "beta"):
            await append(store, tenant, 1, 2)
        daemon = store.projection_daemon()
        await daemon.catch_up()
        with pytest.raises(ConfigurationError, match="keep apart"):
            await daemon.rebuild(Copies, tenant="acme")
        await daemon.rebuild(Copies)
        async with store.query_session(tenant="acme") as session:
            assert await session.query(Shared).count() == 4


@baseline("composite_after_store_wide_rebuild", "a_tenant_with_fewer_events_than_another_misses_nothing")
@baseline("store_wide_composite_rebuild_after_progress", "rebuilding_every_tenant_after_the_members_have_progressed")
@baseline("per_tenant_composite_rebuild_after_progress", "rebuilding_one_tenant_after_its_members_have_progressed")
@baseline("Bug_4705_versioned_composite_per_tenant", "continuous_composite_under_per_tenant_partitioning")
@pytest.mark.parametrize("version", [1, 2])
async def test_composite_projections(database: Database, version: int) -> None:
    store = database.store()
    both = store.projections.composite("Both", version=version)
    both.snapshot(Counter)
    both.add(Reports(), stage=2)
    prefix = "" if version == 1 else f":V{version}"
    async with store:
        await store.storage.add_tenants(["acme", "beta"])
        few, many = await append(store, "acme", 1), await append(store, "beta", *range(1, 10))
        async with store.projection_daemon(QUICK) as daemon:
            await store.wait_for_non_stale_projection_data(SOON)
            for tenant in (None, "acme", "beta"):
                await daemon.rebuild("Both", tenant=tenant)
                assert (await total(store, "acme", few, Report), await total(store, "beta", many, Report)) == (1, 45)
            await append(store, "acme", 5, stream=few)
            await append(store, "beta", 5, stream=many)
            await store.wait_for_non_stale_projection_data(SOON)
        assert (await total(store, "acme", few, Report), await total(store, "beta", many, Report)) == (6, 50)
    progress = database.progress()
    for name in ("Both", "Counter", "Reports"):
        assert (progress[f"{name}{prefix}:All:acme"], progress[f"{name}{prefix}:All:beta"]) == (2, 10)


@baseline(
    "dynamic_tenant_lifecycle_during_continuous_daemon",
    "tenant_added_mid_run_converges_via_coordinator_and_removal_reaps_the_agent",
)
@baseline(
    "daemon_before_the_first_tenant_is_registered",
    "there_are_no_tenants_to_run_agents_for",
    "a_store_global_rebuild_has_nothing_to_rebuild",
    "catch_up_has_nothing_to_catch_up",
)
async def test_tenants_come_and_go_while_the_daemon_runs(database: Database) -> None:
    store = database.store()
    store.projections.snapshot(Counter, SnapshotLifecycle.ASYNC)
    async with store:
        daemon = store.projection_daemon(QUICK)
        await daemon.catch_up()
        await daemon.rebuild(Counter)
        await daemon.start()
        await store.storage.add_tenants(["acme"])
        await append(store, "acme", 1, 2, 3)
        await store.wait_for_non_stale_projection_data(SOON)
        await store.storage.add_tenants(["late"])
        stream = await append(store, "late", 7, 8)
        await store.wait_for_non_stale_projection_data(SOON)
        assert await total(store, "late", stream) == 15
        await store.storage.remove_tenants(["acme"])
        await append(store, "late", 1, stream=stream)
        await store.wait_for_non_stale_projection_data(SOON)
        await asyncio.sleep(0.3)
        assert not daemon.failures
        assert not [name for name in database.progress() if name.endswith(":acme")]
        # It starts from the beginning if it comes back.
        await store.storage.add_tenants(["acme"])
        stream = await append(store, "acme", 4)
        await store.wait_for_non_stale_projection_data(SOON)
        assert await total(store, "acme", stream) == 4
        await daemon.stop()
    assert database.progress()["Counter:All:acme"] == 1


async def test_a_tenant_that_is_being_removed_gets_no_mark(store: DocumentStore, database: Database) -> None:
    await append(store, "acme", 1)
    with psycopg.connect(database.conninfo) as connection:
        registry = sql.Identifier(database.schema, "mt_tenant_partitions")
        connection.execute(sql.SQL("delete from {} where partition_value = 'acme'").format(registry))
        daemon = asyncio.create_task(store.projection_daemon().catch_up())
        await asyncio.sleep(0.5)
        assert not daemon.done()
        connection.commit()
    await asyncio.wait_for(daemon, SOON.total_seconds())
    assert not [name for name in database.progress() if name.endswith(":acme")]


async def test_a_tenant_can_be_removed_while_it_is_busy(store: DocumentStore, database: Database) -> None:
    async def busy() -> None:
        while True:
            await append(store, "acme", 1)

    async with store.projection_daemon(QUICK) as daemon:
        for _ in range(3):
            tasks = [asyncio.create_task(busy()) for _ in range(3)]
            await asyncio.sleep(0.3)
            await store.storage.remove_tenants(["acme"])
            done, _ = await asyncio.wait(tasks, timeout=SOON.total_seconds())
            assert {type(task.exception()) for task in done} == {UnknownTenantError}
            assert len(done) == len(tasks)
            await asyncio.sleep(0.2)
            assert not [name for name in database.progress() if name.endswith(":acme")]
            await store.storage.add_tenants(["acme"])
        stream = await append(store, "acme", 5)
        await store.wait_for_non_stale_projection_data(SOON)
        assert await total(store, "acme", stream) == 5
        assert not daemon.failures


@baseline(
    "multi_node_hotcold_single_database_partitioned_events",
    "two_hotcold_nodes_fan_out_per_tenant_agents_under_store_global_shard_locks",
)
async def test_one_of_many_daemons_runs_a_projection_for_all_tenants(store: DocumentStore, database: Database) -> None:
    settings = replace(QUICK, mode=DaemonMode.HOT_COLD)
    other = database.store()
    other.projections.snapshot(Counter, SnapshotLifecycle.ASYNC)
    other.projections.add(Tallies(), ProjectionLifecycle.ASYNC)
    async with other:
        first, second = store.projection_daemon(settings), other.projection_daemon(settings)
        await first.start()
        await second.start()
        streams = {tenant: await append(store, tenant, 1) for tenant in ("acme", "beta")}
        await store.wait_for_non_stale_projection_data(SOON)
        owners: dict[str, set[int]] = {}
        for number, daemon in enumerate((first, second)):
            for name in daemon.running:
                owners.setdefault(name.partition(":")[0], set()).add(number)
        assert {name: len(numbers) for name, numbers in owners.items()} == {"Counter": 1, "Tally": 1}
        await first.stop()
        for tenant, stream in streams.items():
            await append(store, tenant, 1, stream=stream)
        await other.wait_for_non_stale_projection_data(SOON)
        assert [await total(store, tenant, stream) for tenant, stream in streams.items()] == [2, 2]
        await second.stop()


@baseline(
    "Bug_4867_per_tenant_high_water_advancement",
    "gap_above_the_persisted_mark_holds_within_the_stale_threshold_then_skips_past_it",
    "current_mark_advances_from_the_persisted_row_to_the_committed_height",
    "a_per_tenant_skip_is_recorded_for_its_tenant_and_a_late_event_inside_it_is_found",
)
async def test_a_gap_only_holds_up_its_own_tenant(database: Database) -> None:
    store = database.store(late_events=LateEventDetection(interval=timedelta(milliseconds=100)))
    store.projections.snapshot(Counter, SnapshotLifecycle.ASYNC)
    async with store, await psycopg.AsyncConnection.connect(database.conninfo) as late:
        await store.storage.add_tenants(["acme", "beta"])
        await store.storage.apply_all_configured_changes_to_database()
        stream = await append(store, "acme", 1)
        slow = NewStream(id=uuid4(), events=[Raised(by=10), Raised(by=20)], aggregate=Counter)
        await store.bulk_insert_streams([slow], tenant="acme", connection=late)
        after, elsewhere = await append(store, "acme", 100), await append(store, "beta", 1, 2, 3, 4, 5)
        patient = replace(QUICK, skip_live_gap_after=None)
        async with store.projection_daemon(patient):
            await store.wait_for_projections(EventPosition(5, "beta"), Counter, timeout=SOON)
            assert await total(store, "beta", elsewhere) == 15
            await asyncio.sleep(0.5)
            assert (await total(store, "acme", stream), await total(store, "acme", after)) == (1, None)
        async with store.projection_daemon(QUICK):
            await store.wait_for_non_stale_projection_data(SOON)
            assert await total(store, "acme", after) == 100
            skips = database.execute("select tenant_id, starting_sequence, ending_sequence from mt_high_water_skips")
            assert skips == [("acme", 1, 4)]
            await late.commit()
            async with asyncio.timeout(SOON.total_seconds()):
                while await total(store, "acme", slow.id) != 30:  # noqa: ASYNC110
                    await asyncio.sleep(0.05)
    assert database.progress()["HighWaterMark:acme"] == 4


@baseline(
    "high_water_advance_contract_tests",
    "a_named_tenant_previews_and_advances_its_own_mark_only",
    "an_expectation_needs_a_named_tenant_and_then_guards_only_that_one",
    "the_advanced_overload_advances_the_tenants_own_mark",
)
async def test_moving_a_mark_by_hand(store: DocumentStore, database: Database) -> None:
    await append(store, "acme", 1, 2)
    await append(store, "beta", 1, 2, 3)
    seen = await store.preview_high_water_advance(tenant="acme")
    assert (seen.mark, seen.ceiling, seen.missing, seen.tenant_id) == (0, 2, 0, "acme")
    for refused in (store.preview_high_water_advance, store.advance_high_water_mark_to_latest):
        with pytest.raises(ConfigurationError, match="name the tenant"):
            await refused()
    moved = await store.advance_high_water_mark_to_latest(tenant="acme", expected=0)
    assert (moved.previous, moved.mark, moved.tenant_id) == (0, 2, "acme")
    assert database.progress()["HighWaterMark:acme"] == 2
    assert "HighWaterMark:beta" not in database.progress()


@baseline(
    "rewind_subscription_under_partitioning",
    "rewinding_every_tenant_to_the_beginning_replays_each_tenant_through_its_own_agent",
    "rewinding_one_tenant_moves_only_that_tenant",
    "rewinding_every_tenant_to_a_sequence_number_is_refused_and_changes_nothing",
)
@baseline(
    "rewind_subscription_per_tenant_pin",
    "per_tenant_RewindSubscriptionAsync_replays_only_that_tenant",
    "tenantless_RewindSubscriptionAsync_does_NOT_throw_under_partitioning",
)
async def test_rewinding_a_subscription(database: Database) -> None:
    store, recorder = database.store(), Recorder()
    store.projections.subscribe(recorder)
    everything = [("acme", 1), ("acme", 2), ("beta", 1)]
    async with store:
        await store.storage.add_tenants(["acme", "beta"])
        await append(store, "acme", 1, 2)
        await append(store, "beta", 1)
        daemon = store.projection_daemon()

        async def again(**where: Any) -> list[tuple[str, int]]:  # noqa: ANN401
            recorder.seen.clear()
            await daemon.rewind_subscription(Recorder, **where)
            await daemon.catch_up()
            return sorted(recorder.seen)

        await daemon.catch_up()
        assert sorted(recorder.seen) == everything
        assert await again() == everything
        assert await again(tenant="acme") == everything[:2]
        assert await again(tenant="acme", after=1) == [("acme", 2)]
        with pytest.raises(ConfigurationError, match="name the tenant"):
            await again(after=1)
        [(moment,)] = database.execute("select timestamp from mt_events where tenant_id = 'beta'")
        assert await again(since=moment) == [("beta", 1)]


@baseline(
    "per_tenant_subscription_starting_position", "start_all_starts_a_subscribe_from_present_agent_for_every_tenant"
)
async def test_starting_with_the_present_of_each_tenant(database: Database) -> None:
    store, recorder = database.store(), Recorder(StartFrom.present())
    store.projections.subscribe(recorder)
    async with store:
        await store.storage.add_tenants(["acme", "beta"])
        await append(store, "acme", 1, 2, 3)
        await append(store, "beta", 1)
        daemon = store.projection_daemon()
        await daemon.catch_up()
        await append(store, "acme", 1)
        await append(store, "beta", 1)
        await daemon.catch_up()
    assert sorted(recorder.seen) == [("acme", 4), ("beta", 2)]


@baseline(
    "read_your_writes_under_partitioning",
    "the_position_is_the_tenants_own_sequence",
    "another_tenant_being_further_along_does_not_count",
    "reached_for_each_tenant_once_the_daemon_runs",
)
async def test_waiting_for_the_events_of_a_tenant(store: DocumentStore) -> None:
    await append(store, "acme", *range(1, 6))
    await store.projection_daemon().catch_up()
    async with store.lightweight_session(tenant="beta") as session:
        session.events.append(uuid4(), Raised(by=1))
        await session.save_changes()
        position = session.last_appended_position
    assert position is not None
    assert (position.sequence, position.tenant_id) == (1, "beta")
    assert not (await store.wait_for_projections(position, Counter, timeout=timedelta(milliseconds=100))).reached
    with pytest.raises(ConfigurationError, match="needs a tenant"):
        await store.wait_for_projections(EventPosition(1), Counter, timeout=SOON)
    async with store.projection_daemon(QUICK):
        assert (await store.wait_for_projections(position, Counter, timeout=SOON)).reached


@baseline(
    "removing_a_tenant_clears_its_projection_floors",
    "DeleteAllTenantDataAsync_removes_the_tenants_floors",
    "RemoveMartenManagedTenantsAsync_removes_the_tenants_floors",
)
@pytest.mark.parametrize("completely", [True, False])
async def test_floors_belong_to_a_tenant(store: DocumentStore, database: Database, completely: bool) -> None:
    first, second = await append(store, "acme", 1, 2), await append(store, "beta", 1, 2)
    with pytest.raises(ConfigurationError, match="name the tenant"):
        await store.set_projection_floor(Counter, 1)
    await store.set_projection_floor(Counter, 1, tenant="acme")
    assert await store.fetch_projection_floor(Counter, tenant="acme") == 1
    assert await store.fetch_projection_floor(Counter, tenant="beta") is None
    daemon = store.projection_daemon()
    await daemon.catch_up()
    assert (await total(store, "acme", first), await total(store, "beta", second)) == (2, 3)
    await daemon.rebuild(Counter)
    assert (await total(store, "acme", first), await total(store, "beta", second)) == (2, 3)
    if completely:
        await store.storage.remove_tenants(["acme"])
    else:
        await store.clean.delete_all_tenant_data("acme")
    assert database.execute("select * from mt_event_projection_floors") == []
    assert database.events() == [("beta", 1), ("beta", 2)]
    assert "acme" not in database.sequences()


@baseline(
    "cross_tenant_event_regressions",
    "masking_one_tenant_must_not_rewrite_another_tenants_events",
    "masking_still_masks_the_tenant_it_was_asked_to",
    "compacting_one_tenants_stream_must_not_delete_another_tenants_events",
    "compaction_still_compacts_the_stream_it_was_asked_to",
    "skipping_by_tenant_skips_only_that_tenants_event",
)
@baseline(
    "rewriting_stored_events_per_tenant",
    "every_tenants_events_are_rewritten_although_they_share_sequence_numbers",
    "one_tenant_is_rewritten_alone_and_the_others_keep_their_rows",
)
async def test_history_is_only_changed_for_one_tenant(store: DocumentStore) -> None:
    streams = {tenant: await append(store, tenant, 1, 2, 3) for tenant in ("acme", "beta")}
    await store.projection_daemon().catch_up()

    async def amounts(tenant: str) -> list[Any]:
        async with store.query_session(tenant=tenant) as session:
            return [getattr(each.data, "by", None) for each in await session.events.fetch_stream(streams[tenant])]

    store.events.add_masking_rule(Raised, lambda event: Raised(by=-event.by))
    assert await store.apply_event_data_masking(fields(Event).version >= 1, tenant="acme") == 3
    assert (await amounts("acme"), await amounts("beta")) == ([-1, -2, -3], [1, 2, 3])

    async with store.query_session(tenant="beta") as session:
        foreign = (await session.events.fetch_stream(streams["beta"]))[0]
    async with store.lightweight_session(tenant="acme") as session:
        session.events.overwrite_event(foreign)
        with pytest.raises(EventNotFoundError):
            await session.save_changes()

    def more(event: Raised) -> Raised:
        return Raised(by=event.by + 10)

    with pytest.raises(ConfigurationError, match="name the tenant"):
        await store.rewrite_stored_events(transforms={Raised: more}, stop_after=1)
    assert (await store.rewrite_stored_events(transforms={Raised: more}, tenant="beta", stop_after=2)).rewritten == 2
    assert (await amounts("acme"), await amounts("beta")) == ([-1, -2, -3], [11, 12, 3])
    assert (await store.rewrite_stored_events(transforms={Raised: more}, batch_size=1)).rewritten == 6
    assert (await amounts("acme"), await amounts("beta")) == ([9, 8, 7], [21, 22, 13])

    with pytest.raises(ConfigurationError, match="name the tenant"):
        await store.mark_events_as_skipped([2])
    await store.mark_events_as_skipped([2], tenant="acme")
    assert (await amounts("acme"), await amounts("beta")) == ([9, 7], [21, 22, 13])

    async with store.lightweight_session(tenant="acme") as session:
        assert await session.events.compact_stream(Counter, streams["acme"])
        await session.save_changes()
    assert (await amounts("acme"), await amounts("beta")) == ([None], [21, 22, 13])


@baseline("dcb_tag_append_under_partitioning", "dcb_tag_query_round_trips_per_tenant")
@baseline("dcb_cross_tenant_query_isolation_pin", "tag_query_under_partitioning_returns_only_own_tenant_event")
@baseline("dcb_diagnostics_under_partitioning", "events_read_with_their_tags_carry_their_own_tenants_tags")
@baseline(
    "removing_a_tenant_with_tagged_events", "removing_a_tenant_takes_its_tag_rows_and_leaves_another_tenants_alone"
)
@pytest.mark.parametrize("tag_storage", TagStorage)
async def test_tags_belong_to_a_tenant(database: Database, tag_storage: TagStorage) -> None:
    store = database.store(tag_storage=tag_storage)
    store.events.register_tag(Region, "region")

    async def tag(tenant: str, region: str, amount: int) -> None:
        async with store.lightweight_session(tenant=tenant) as session:
            session.events.append(uuid4(), NewEvent(Raised(by=amount), tags=[Region(region)]))
            await session.save_changes()

    async with store:
        await store.storage.add_tenants(["acme", "beta"])
        await tag("acme", "north", 1)
        await tag("beta", "south", 2)
        await tag("beta", "north", 3)
        query = TagQuery(Region("north"))
        for tenant, expected in (("acme", [1]), ("beta", [3])):
            async with store.query_session(tenant=tenant) as session:
                assert [each.data.by for each in await session.events.query_by_tags(query)] == expected
                read = await session.events.query_all_raw_events().include_tags().to_list()
                assert [[tag.root for tag in each.tags or ()] for each in read] == (
                    [["north"]] if tenant == "acme" else [["south"], ["north"]]
                )
        await store.storage.remove_tenants(["acme"])
        async with store.query_session(tenant="beta") as session:
            assert len(await session.events.query_by_tags(query)) == 1


@baseline(
    "removing_a_tenant_with_natural_key_rows",
    "a_removed_and_re_added_tenant_can_reuse_its_natural_keys",
    "RemoveMartenManagedTenantsAsync_takes_the_tenants_natural_key_rows_and_leaves_another_tenants_alone",
)
@pytest.mark.parametrize("lifecycle", [SnapshotLifecycle.INLINE, SnapshotLifecycle.ASYNC])
async def test_natural_keys_belong_to_a_tenant(database: Database, lifecycle: SnapshotLifecycle) -> None:
    store = database.store(partition_tenants=ManagedTenantPartitions())
    store.projections.snapshot(Badge, lifecycle)

    async def name(tenant: str) -> UUID:
        async with store.lightweight_session(tenant=tenant) as session:
            stream = uuid4()
            session.events.append(stream, Named(name="A-1"))
            await session.save_changes()
            return stream

    async def found(tenant: str) -> UUID | None:
        async with store.query_session(tenant=tenant) as session:
            badge = await session.events.fetch_latest(Badge, Code("A-1"))
            return badge.id if badge else None

    async with store:
        await store.storage.add_tenants(["acme", "beta"])
        streams = {tenant: await name(tenant) for tenant in ("acme", "beta")}
        await store.projection_daemon().rebuild(Badge, tenant="acme")
        assert {tenant: await found(tenant) for tenant in streams} == streams
        await store.projection_daemon().rebuild(Badge)
        assert {tenant: await found(tenant) for tenant in streams} == streams
        await store.storage.remove_tenants(["acme"])
        await store.storage.add_tenants(["acme"])
        streams["acme"] = await name("acme")
        assert {tenant: await found(tenant) for tenant in streams} == streams


@baseline(
    "bulk_insert_draws_from_the_tenants_own_sequence",
    "the_tenants_sequence_ends_at_max_seq_id_and_a_live_append_continues_after_it",
)
@baseline(
    "preserve_sequence_streaming_bulk_import",
    "preserves_gappy_source_seq_ids_advances_the_tenant_sequence_and_seeds_high_water",
)
async def test_bulk_inserts_use_the_sequence_of_the_tenant(store: DocumentStore, database: Database) -> None:
    await append(store, "beta", *range(1, 8))
    streams = [NewStream(id=uuid4(), events=[Raised(by=1), Raised(by=2)]) for _ in range(3)]
    assert await store.bulk_insert_streams(streams, tenant="acme") == 6
    await append(store, "acme", 1)
    assert database.sequences() == {"acme": 7, "beta": 7}
    with pytest.raises(UnknownTenantError):
        await store.bulk_insert_streams([NewStream(id=uuid4(), events=[Raised(by=1)])], tenant="nobody")

    async with store.query_session(tenant="acme") as session:
        states = await session.events.query_stream_states().to_list()
        events = [each for each in await session.events.query_all_raw_events().to_list() if each.sequence != 4]
    await store.storage.add_tenants(["copy"])
    moved: list[Event[Any]] = [replace(each, sequence=each.sequence * 10) for each in events]
    await store.import_events(states, moved, tenant="copy", keep_sequences=True)
    await append(store, "copy", 9)
    assert [last for tenant, last in database.events() if tenant == "copy"] == [10, 20, 30, 50, 60, 70, 71]
    assert database.progress()["HighWaterMark:copy"] == 70
    async with store.projection_daemon(replace(QUICK, stale_gap_after=timedelta(hours=1))):
        await store.wait_for_non_stale_projection_data(SOON)
    assert await total(store, "copy", "all", Tally) == sum(each.data.by for each in events) + 9


async def test_health(store: DocumentStore, database: Database) -> None:
    await append(store, "acme", *range(10))
    await append(store, "beta", 1)
    await store.projection_daemon().catch_up()
    lag = ProjectionLagCheck(store, max_event_lag=2)
    mark = HighWaterCheck(store, stale_after=timedelta(0))
    assert (await lag()).status is (await mark()).status is HealthStatus.HEALTHY
    database.execute("update mt_event_progression set last_seq_id = 0 where name = 'Counter:All:acme'")
    report = await lag()
    assert report.status is HealthStatus.UNHEALTHY
    assert report.details == {"late": ["Counter:All:acme"]}
    await append(store, "beta", 1, 2, 3)
    report = await mark()
    assert report.status is HealthStatus.UNHEALTHY
    assert "mark of tenant beta has been at 1" in report.description


async def test_parked_documents_only_count_for_their_tenant(database: Database) -> None:
    class Fragile(BaseModel):
        id: UUID
        total: int = 0

        @applies
        def raised(self, event: Raised) -> None:
            if event.by < 0 and not repaired:
                raise ValueError(event.by)
            self.total += event.by

    repaired = False
    store = database.store()
    store.projections.snapshot(Fragile, SnapshotLifecycle.ASYNC)
    async with store:
        await store.storage.add_tenants(["acme", "beta"])
        good, bad = await append(store, "acme", 1), await append(store, "acme", -1)
        other = await append(store, "beta", -5)
        await append(store, "acme", 2, stream=bad)
        daemon = store.projection_daemon()
        await daemon.catch_up()
        assert {(each.tenant_id, each.identity) for each in await daemon.parked_identities()} == {
            ("acme", bad),
            ("beta", other),
        }
        assert (await total(store, "acme", good, Fragile), await total(store, "acme", bad, Fragile)) == (1, None)
        repaired = True
        [result] = await daemon.replay_parked_identities(Fragile, tenant="acme")
        assert (result.identity, await total(store, "acme", bad, Fragile)) == (bad, 1)
        await daemon.rebuild(Fragile, tenant="beta")
        assert await daemon.parked_identities() == []
        assert await total(store, "beta", other, Fragile) == -5


@baseline(
    "schema_groundwork_for_partitioned_events",
    "validate_throws_when_combined_with_single_tenancy",
    "validate_throws_on_archived_partitioning_combination",
)
async def test_options_that_are_refused(database: Database) -> None:
    with pytest.raises(ConfigurationError, match="CONJOINED"):
        StoreOptions(partition_events_by_tenant=True)
    with pytest.raises(ConfigurationError, match="partition_archived_streams"):
        database.store(partition_archived_streams=True)
    async with database.store(partition_events_by_tenant=False) as store:
        await append(store, "acme", 1)
    # Its events would need other numbers.
    with pytest.raises(SchemaMismatchError, match="cannot be split by tenant"):
        await database.store().storage.apply_all_configured_changes_to_database()
    with pytest.raises(SchemaMismatchError):
        async with database.store(auto_create=AutoCreate.NONE):
            pass
    with pytest.raises(SchemaMismatchError, match="cannot be split by tenant"):
        await database.store().storage.add_tenants(["acme"])


async def test_deleting_all_events_starts_every_tenant_anew(store: DocumentStore, database: Database) -> None:
    await append(store, "acme", 1, 2)
    await store.projection_daemon().catch_up()
    await store.clean.delete_all_event_data()
    assert database.events() == []
    await append(store, "acme", 1)
    assert database.events() == [("acme", 1)]
    await store.projection_daemon().catch_up()
    assert database.progress()["Counter:All:acme"] == 1


class Slow(EventProjection):
    def __init__(self) -> None:
        super().__init__()
        self.gate, self.is_full = asyncio.Event(), asyncio.Event()
        self.at_work = 0
        self.most_at_work = 0
        self.done = 0

    @projects
    async def wait(self, event: Raised) -> None:
        assert event.by == 1
        self.at_work += 1
        if self.at_work == 4:
            self.is_full.set()
        self.most_at_work = max(self.most_at_work, self.at_work)
        await self.gate.wait()
        self.at_work -= 1
        self.done += 1


async def test_many_tenants_take_turns(database: Database, monkeypatch: pytest.MonkeyPatch) -> None:
    # Those that wait for a turn have not failed, however long it takes.
    make_pool = Lifeline.make_pool

    def impatient(*args: object, **settings: object) -> AsyncConnectionPool[Any]:
        pool = make_pool(*args, **settings)  # type: ignore[arg-type]
        pool.timeout = 0.5
        return pool

    monkeypatch.setattr(Lifeline, "make_pool", impatient)
    store, slow = database.store(), Slow()
    store.projections.add(slow, ProjectionLifecycle.ASYNC)
    tenants = [f"tenant{number}" for number in range(12)]
    async with store:
        await store.storage.add_tenants(tenants)
        for tenant in tenants:
            await append(store, tenant, 1)
        daemon = store.projection_daemon(QUICK)
        await daemon.start()
        async with asyncio.timeout(SOON.total_seconds()):
            await slow.is_full.wait()
        await asyncio.sleep(1)
        assert not daemon.failures
        # Those that have not begun when the daemon stops leave their events for later.
        stopping = asyncio.create_task(daemon.stop())
        await asyncio.sleep(0.1)
        slow.gate.set()
        await stopping
        assert (slow.done, slow.most_at_work) == (4, 4)
        async with store.projection_daemon(QUICK) as daemon:
            await store.wait_for_non_stale_projection_data(SOON)
            assert not daemon.failures
        assert (slow.done, slow.most_at_work) == (12, 4)


@baseline(
    "removing_a_tenant_clears_its_projection_floors",
    "RemoveMartenManagedTenantsAsync_removes_the_tenants_high_water_skips_and_late_events",
)
async def test_notes_about_gaps_belong_to_a_tenant(database: Database) -> None:
    async with database.store(late_events=LateEventDetection()) as store:
        await store.storage.add_tenants(["acme", "beta"])
        for tenant in ("acme", "beta"):
            await append(store, tenant, 1)
        database.execute(
            "insert into mt_high_water_skips (ending_sequence, tenant_id, starting_sequence, gaps)"
            " values (10, 'acme', 5, '{6,6}'), (10, 'beta', 5, '{6,6}')"
        )
        database.execute(
            "insert into mt_high_water_late_events (seq_id, tenant_id, stream_id, event_type,"
            " skip_starting_sequence, skip_ending_sequence)"
            " values (6, 'acme', 'a', 'x', 5, 10), (6, 'beta', 'b', 'x', 5, 10)"
        )
        await store.storage.remove_tenants(["acme"])
        assert database.execute("select tenant_id from mt_high_water_skips") == [("beta",)]
        assert database.execute("select tenant_id from mt_high_water_late_events") == [("beta",)]


@baseline("Bug_4665_catch_up_uses_global_high_water", "force_catch_up_advances_async_projection_under_partitioning")
async def test_catching_up_ignores_the_sequence_of_the_store(store: DocumentStore, database: Database) -> None:
    """Which no tenant uses, but that may have moved on before the events were partitioned."""
    tenants = ["acme", "beta", "gamma", "delta", "epsilon"]
    await store.storage.add_tenants(tenants)
    last = {}
    for _ in range(16):
        for tenant in tenants:
            last[tenant] = await append(store, tenant, 1, 1)
    database.execute("select setval('mt_events_sequence', 10000)")
    await store.projection_daemon(QUICK).catch_up()
    assert {tenant: await total(store, tenant, stream) for tenant, stream in last.items()} == dict.fromkeys(tenants, 2)
    for tenant in tenants:
        assert await total(store, tenant, "all", Tally) == 32


@baseline(
    "per_tenant_progression_records_affected_check", "a_clean_per_tenant_daemon_run_reports_no_progression_problems"
)
async def test_rebuilding_each_tenant_warns_of_nothing(
    store: DocumentStore, database: Database, caplog: pytest.LogCaptureFixture
) -> None:
    await append(store, "acme", 1, 2, 3)
    await append(store, "beta", 1, 2, 3, 4, 5)
    with caplog.at_level("WARNING"):
        for tenant in ("acme", "beta"):
            await store.projection_daemon(QUICK).rebuild(Counter, tenant=tenant)
    progress = database.progress()
    assert (progress["Counter:All:acme"], progress["Counter:All:beta"]) == (3, 5)
    assert not caplog.records


HYPHENS = "CoreTests.Bug_4924_hyphenated_tenant_id_sequence_name"


@pytest.mark.baseline(
    f"{HYPHENS}.re_applying_schema_does_not_reset_a_hyphenated_tenants_sequence",
    f"{HYPHENS}.schema_apply_handles_a_partition_suffix_that_needs_quoting",
)
@pytest.mark.baseline(
    "CoreTests.sql_injection_via_tenant_id_partition_suffix.quoted_sequence_name_resolves_in_both_sql_positions"
)
@pytest.mark.parametrize("tenant", ["tenant-a", "Tenant.B", "6f1a3c2e-5b1d-4f0a-9c3e-8d7b6a5f4e3c"])
async def test_a_partition_name_that_needs_quotes(database: Database, tenant: str) -> None:
    """`add_tenants` refuses such names, but an older store of .NET can have left some."""
    async with database.store() as store:
        await store.storage.apply_all_configured_changes_to_database()
    database.execute(
        f"insert into mt_tenant_partitions (partition_value, partition_suffix) values ('{tenant}', '{tenant}')"  # noqa: S608
    )
    async with database.store() as store:
        await store.storage.apply_all_configured_changes_to_database()
        assert list(database.sequences()) == [tenant]
        await append(store, tenant, 1, 2)
        before = database.sequences()
        assert before[tenant] == 2
        await store.storage.apply_all_configured_changes_to_database()
        assert database.sequences() == before
        await append(store, tenant, 3)
    assert database.events() == [(tenant, 1), (tenant, 2), (tenant, 3)]


@baseline("cross_tenant_event_regressions", "the_tenantless_overload_must_not_skip_another_tenants_event")
async def test_skipping_an_event_needs_its_tenant(store: DocumentStore) -> None:
    ours, theirs = [await append(store, tenant, 1) for tenant in ("acme", "beta")]
    with pytest.raises(ConfigurationError, match="name the tenant"):
        await store.mark_events_as_skipped([1])

    async def lengths() -> list[int]:
        found = []
        for tenant, stream in (("acme", ours), ("beta", theirs)):
            async with store.query_session(tenant=tenant) as session:
                found.append(len(await session.events.fetch_stream(stream)))
        return found

    assert await lengths() == [1, 1]
    await store.mark_events_as_skipped([1], tenant="acme")
    assert await lengths() == [0, 1]


@baseline("dcb_diagnostics_under_partitioning", "a_lost_boundary_names_its_own_tenants_conflicting_event")
@pytest.mark.parametrize("tag_storage", TagStorage)
async def test_a_conflict_names_the_event_of_the_tenant(database: Database, tag_storage: TagStorage) -> None:
    class Seen(BaseModel):
        total: int = 0

        @applies
        def raised(self, event: Raised) -> None:
            self.total += event.by

    store = database.store(tag_storage=tag_storage)
    store.events.register_tag(Region, "region")
    store.events.register_tag(Code, "code")

    async def tag(tenant: str, *tags: RootModel[str]) -> int:
        async with store.lightweight_session(tenant=tenant) as session:
            stream = uuid4()
            session.events.append(stream, NewEvent(Raised(by=1), tags=tags))
            await session.save_changes()
            [event] = await session.events.fetch_stream(stream)
            return event.sequence

    async with store:
        await store.storage.add_tenants(["acme", "beta"])
        await tag("acme", Region("north"), Code("a"))
        await tag("beta", Region("north"))
        async with store.lightweight_session(tenant="acme") as session:
            query = TagQuery(Region("north")) | TagQuery(Code("a"))
            boundary = await session.events.fetch_for_writing_by_tags(Seen, query)
            await tag("beta", Region("north"))
            await tag("beta", Region("north"))
            conflicting = await tag("acme", Region("north"), Code("b"))
            boundary.append(NewEvent(Raised(by=5), tags=[Code("a")]))
            with pytest.raises(TagConcurrencyError) as raised:
                await session.save_changes()
    assert conflicting == 2
    assert raised.value.conflicting_sequence == conflicting
    assert raised.value.conflicting_event_type == "raised"
    assert raised.value.conflicting_tags == (Region("north"),)


@pytest.mark.parametrize("schema_first", [False, True])
async def test_the_first_tenant_comes_while_the_daemon_runs(database: Database, *, schema_first: bool) -> None:
    store = database.store()
    store.projections.snapshot(Counter, SnapshotLifecycle.ASYNC)
    async with store:
        if schema_first:
            await store.storage.apply_all_configured_changes_to_database()
        async with store.projection_daemon(QUICK) as daemon:
            await asyncio.sleep(0.2)
            assert daemon.running == []
            await store.storage.add_tenants(["first"])
            stream = await append(store, "first", 1, 2, 4)
            await store.wait_for_non_stale_projection_data(SOON)
            assert await total(store, "first", stream) == 7
            assert daemon.running == ["Counter:All:first"]
    assert database.progress()["Counter:All:first"] == 3


@baseline(
    "rewriting_stored_events_per_tenant",
    "a_job_run_for_the_whole_database_goes_tenant_by_tenant_with_its_own_ceiling_and_cursor",
)
async def test_rewriting_the_events_of_all_tenants(store: DocumentStore) -> None:
    """Each tenant has events with the same numbers, and one has more of them."""
    streams = {"acme": await append(store, "acme", 1, 2), "beta": await append(store, "beta", 3, 4)}
    await append(store, "beta", 5, stream=streams["beta"])

    async def amounts() -> dict[str, list[int]]:
        found = {}
        for tenant, stream in streams.items():
            async with store.query_session(tenant=tenant) as session:
                found[tenant] = [event.data.by for event in await session.events.fetch_stream(stream)]
        return found

    def larger(event: Raised) -> Raised:
        return Raised(by=event.by + 100)

    done = await store.rewrite_stored_events(transforms={Raised: larger}, batch_size=1)
    assert (done.visited, done.rewritten) == (5, 5)
    assert await amounts() == {"acme": [101, 102], "beta": [103, 104, 105]}
    again = await store.rewrite_stored_events(transforms={Raised: larger}, batch_size=1, resume_from=done.cursor)
    assert again.rewritten == 0


@baseline("timestamp_source_per_append_mode", "QuickWithServerTimestamps_mode_honors_caller_supplied_timestamp")
async def test_a_moment_of_your_own(store: DocumentStore) -> None:
    moment, stream = datetime(2020, 1, 2, 3, 4, 5, tzinfo=UTC), uuid4()
    async with store.lightweight_session(tenant="acme") as session:
        session.events.append(stream, NewEvent(Raised(by=1), timestamp=moment), Raised(by=2))
        await session.save_changes()
        own, usual = await session.events.fetch_stream(stream)
        assert own.timestamp == moment
        assert abs(usual.timestamp - datetime.now(UTC)) < timedelta(minutes=5)


@baseline("Bug_4867_per_tenant_high_water_advancement", "a_persisted_mark_is_never_rewound_below_itself")
async def test_a_mark_does_not_go_back(store: DocumentStore, database: Database) -> None:
    await append(store, "acme", 1, 2, 3)
    await store.projection_daemon(QUICK).catch_up()
    assert database.progress()["HighWaterMark:acme"] == 3
    database.execute("update mt_event_progression set last_seq_id = 99 where name = 'HighWaterMark:acme'")
    async with store.projection_daemon(QUICK):
        await append(store, "acme", 1)
        await asyncio.sleep(0.5)
    assert database.progress()["HighWaterMark:acme"] == 99


@baseline("vectorized_high_water_detection", "per_tenant_high_water_comes_from_max_seq_id_not_the_tenant_sequence")
@baseline(
    "Bug_4867_per_tenant_high_water_advancement", "tenant_with_no_progression_row_still_seeds_from_committed_max_seq_id"
)
async def test_the_first_mark_comes_from_the_events(store: DocumentStore, database: Database) -> None:
    """Not from the sequence, which can be behind after a restored backup."""
    stream = await append(store, "acme", *[1] * 7)
    database.execute("select setval('mt_events_sequence_acme', 1, false)")
    assert "HighWaterMark:acme" not in database.progress()
    await store.projection_daemon(QUICK).catch_up()
    assert database.progress()["HighWaterMark:acme"] == 7
    assert await total(store, "acme", stream) == 7


@baseline("Bug_5268_concurrent_tag_index_under_partitioning", "the_out_of_band_index_survives_under_partitioning")
async def test_a_tag_index_can_be_built_partition_by_partition(database: Database) -> None:
    """Without a lock on the whole table, which PostgreSQL would need otherwise."""
    index = "idx_mt_events_tags"
    async with database.store() as before:
        await before.storage.add_tenants(["acme", "beta"])
        await append(before, "acme", 1)

    def state() -> list[Any]:
        return database.execute(
            f"select i.indisvalid, (select count(*) from pg_inherits where inhparent = i.indexrelid)"  # noqa: S608
            f" from pg_index i where i.indexrelid = to_regclass('{index}')"
        )

    store = database.store(tag_storage=TagStorage.HSTORE, ignored_event_indexes=frozenset({index}))
    store.events.register_tag(Region, "region")
    async with store:
        await store.storage.apply_all_configured_changes_to_database()
        assert state() == []
        database.execute(f"create index {index} on only mt_events using gin (tags)")
        for tenant in ("acme", "beta"):
            database.execute(f"create index {index}_{tenant} on mt_events_{tenant} using gin (tags)")
            database.execute(f"alter index {index} attach partition {index}_{tenant}")
        assert state() == [(True, 2)]
        assert not await store.storage.apply_all_configured_changes_to_database()
        await store.storage.assert_database_matches_configuration()
        assert state() == [(True, 2)]
        async with store.lightweight_session(tenant="acme") as session:
            session.events.append(uuid4(), NewEvent(Raised(by=5), tags=[Region("north")]))
            await session.save_changes()
            [event] = await session.events.query_by_tags(TagQuery(Region("north")))
            assert event.data == Raised(by=5)


@baseline("per_tenant_events_flag_guards", "defaults_to_false")
def test_events_have_no_partitions_by_default() -> None:
    assert not StoreOptions().partition_events_by_tenant


@baseline(
    "removing_a_tenant_clears_its_projection_floors",
    "RemoveMartenManagedTenantsAsync_removes_the_tenants_event_range_marks",
)
async def test_removing_a_tenant_forgets_its_marks(store: DocumentStore, database: Database) -> None:
    """A tenant that is added again under the same name starts from 1, so they would be wrong."""
    async with store.lightweight_session(tenant="acme") as session:
        session.events.append(uuid4(), Raised(by=1))
        await session.save_changes()
    for tenant, mark in (("acme", 100), ("beta", 200), ("", 300)):
        database.execute(f"insert into mt_event_range_marks (name, tenant_id, mark) values ('job', '{tenant}', {mark})")  # noqa: S608
    await store.storage.remove_tenants(["acme"])
    assert database.execute("select tenant_id, mark from mt_event_range_marks order by 1") == [("", 300), ("beta", 200)]


@baseline("Bug_5062_empty_quick_append", "function_returns_a_non_null_version_for_an_empty_event_array")
async def test_appending_nothing_with_the_function(store: DocumentStore, database: Database) -> None:
    """.NET calls it for streams without events."""
    stream = await append(store, "acme", 1, 2)
    [(found,)] = database.execute(
        f"select mt_quick_append_events('{stream}', null, 'acme', '{{}}'::uuid[], '{{}}'::varchar[], '{{}}'::varchar[],"
        " '{}'::jsonb[], '{}'::bytea[], '{}'::timestamptz[])"
    )
    assert found == [2]
    assert database.events() == [("acme", 1), ("acme", 2)]


@baseline("admin_api_tenant_overloads", "find_event_store_floor_at_time_scopes_to_one_tenant_when_tenantId_is_non_null")
async def test_repeating_since_a_time_finds_the_place_of_each_tenant(database: Database) -> None:
    recorder = Recorder()
    store = database.store()
    store.projections.subscribe(recorder)
    async with store:
        await store.storage.add_tenants(["acme", "beta"])
        await append(store, "acme", 1, 2)
        await append(store, "beta", 1)
        daemon = store.projection_daemon(QUICK)
        await daemon.catch_up()
        recorder.seen.clear()
        for tenant, expected in (("beta", [("beta", 1)]), ("acme", [("acme", 1), ("acme", 2)])):
            await daemon.rewind_subscription(Recorder, since=datetime.now(UTC) - timedelta(days=1), tenant=tenant)
            await daemon.catch_up()
            assert recorder.seen == expected
            recorder.seen.clear()


class Doubtful(Subscription):
    """Reports some events, and goes on."""

    async def process_events(
        self, page: EventRange, controller: SubscriptionController, _: SubscriptionSession
    ) -> ChangeListener | None:
        for event in page.events:
            if event.sequence in (2, 4):
                controller.record_dead_letter_event(event, ValueError("strange"))
        return None


@baseline(
    "per_tenant_subscription_starting_position", "rewinding_a_tenant_shard_moves_only_that_tenants_row_and_dead_letters"
)
@pytest.mark.parametrize("floor", [0, 1, 3])
async def test_repeating_events_forgets_only_what_this_tenant_noted(database: Database, floor: int) -> None:
    store = database.store()
    store.projections.subscribe(Doubtful())

    async def noted(tenant: str) -> list[int]:
        async with store.query_session(tenant=tenant) as session:
            letters = await session.query(DeadLetterEvent).to_list()
        return sorted(each.event_sequence for each in letters if each.tenant_id == tenant)

    async with store:
        await store.storage.add_tenants(["acme", "beta"])
        for tenant in ("acme", "beta"):
            await append(store, tenant, 1, 2, 3, 4, 5)
        daemon = store.projection_daemon(QUICK)
        await daemon.catch_up()
        assert await noted("acme") == await noted("beta") == [2, 4]
        await daemon.rewind_subscription(Doubtful, after=floor, tenant="acme")
        progress = database.progress()
        assert (progress["Doubtful:All:acme"], progress["Doubtful:All:beta"]) == (floor, 5)
        assert await noted("acme") == [sequence for sequence in (2, 4) if sequence <= floor]
        assert await noted("beta") == [2, 4]
