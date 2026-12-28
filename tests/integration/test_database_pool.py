"""A pool of databases that shares out new tenants."""

import asyncio
from collections.abc import AsyncIterator, Callable, Sequence
from datetime import timedelta
from typing import Annotated, Any, override
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DaemonOptions,
    DatabasePool,
    DisabledTenantError,
    ExplicitAssignment,
    ManagedTenantPartitions,
    MultiDatabaseStore,
    NaturalKey,
    NewEvent,
    PooledDatabase,
    QuerySession,
    SmallestDatabase,
    SnapshotLifecycle,
    StoreOptions,
    TenancyStyle,
    TenantAssignment,
    UnknownTenantError,
    applies,
    natural_key_source,
)
from tests.database import MartenDatabases

BASIC = "MultiTenancyTests.sharded_tenancy_tests"
REMOVING = "MultiTenancyTests.sharded_tenancy_remove_lifecycle_tests"
DISABLING = "MultiTenancyTests.sharded_tenancy_soft_delete_tests"
NEVER = "MultiTenancyTests.Bug_5995_sharded_existing_assignment_is_never_reassigned"
EVENTS = "TenantPartitionedEventsTests.sharded_tenancy_per_tenant_events"

QUICK = DaemonOptions(fast_polling=timedelta(milliseconds=50), slow_polling=timedelta(milliseconds=50))
SHARDS = ("shard_01", "shard_02", "shard_03")


class Added(BaseModel):
    amount: int


class Sum(BaseModel):
    id: UUID
    total: int = 0

    @applies
    def added(self, event: Added) -> None:
        self.total += event.amount


class Note(BaseModel):
    id: str
    text: str = ""


class Pool:
    def __init__(self, databases: MartenDatabases) -> None:
        self.main = databases.new(None)
        self.shards = {name: databases.new(None) for name in SHARDS}

    def tenancy(self, assignment: TenantAssignment | None = None, **settings: Any) -> DatabasePool:  # noqa: ANN401
        settings = {"databases": self.shards, **settings}
        return DatabasePool(self.main, schema="pool", assignment=assignment, **settings)

    def store(
        self,
        assignment: TenantAssignment | None = None,
        *,
        by_events: bool = True,
        auto_create: AutoCreate = AutoCreate.CREATE_OR_UPDATE,
    ) -> MultiDatabaseStore:
        options = StoreOptions(
            auto_create=auto_create,
            tenancy=TenancyStyle.CONJOINED,
            partition_tenants=ManagedTenantPartitions(schema="tenants"),
            partition_events_by_tenant=by_events,
        )
        store = MultiDatabaseStore(self.tenancy(assignment), options)
        store.documents.register(Note)
        store.projections.snapshot(Sum, SnapshotLifecycle.ASYNC)
        return store

    def names(self, shard: str, kind: str = "tables", like: str = "%") -> set[str]:
        """The partitions or sequences of tenants."""
        query = "select sequencename from pg_sequences where sequencename like %s"
        if kind == "tables":
            query = "select relname::text from pg_class where relispartition and relkind = 'r' and relname like %s"
        with psycopg.connect(self.shards[shard]) as connection:
            return {name for (name,) in connection.execute(query, (like,)).fetchall()}

    def registered(self, shard: str) -> list[str]:
        with psycopg.connect(self.shards[shard]) as connection:
            query = sql.SQL("select partition_value from tenants.mt_tenant_partitions order by 1")
            return [tenant for (tenant,) in connection.execute(query).fetchall()]


@pytest.fixture
def pool(marten_databases: MartenDatabases) -> Pool:
    return Pool(marten_databases)


@pytest.fixture
async def store(pool: Pool) -> AsyncIterator[MultiDatabaseStore]:
    async with pool.store() as store:
        yield store


async def counts(tenancy: DatabasePool) -> dict[str, int]:
    return {each.identifier: each.tenant_count for each in await tenancy.pooled_databases()}


async def tenants_of(tenancy: DatabasePool) -> dict[str, set[str]]:
    return {each.identifier: set(each.tenants) for each in await tenancy.databases()}


async def write(store: MultiDatabaseStore, tenant: str, stream: UUID) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.store(Note(id="same", text=tenant))
        session.events.append(stream, Added(amount=1))
        await session.save_changes()


@pytest.mark.baseline(
    f"{BASIC}.can_create_store_and_seed_pool",
    f"{BASIC}.hash_assignment_distributes_tenants_across_databases",
    f"{BASIC}.partition_created_after_tenant_assignment",
    f"{BASIC}.document_crud_across_shards",
    f"{BASIC}.event_append_and_query_across_shards",
    f"{BASIC}.build_databases_returns_all_pool_databases",
    f"{BASIC}.tenant_count_updates_correctly",
    f"{EVENTS}.append_event_for_runtime_provisioned_tenant_does_not_throw_42P01",
    f"{EVENTS}.per_tenant_event_sequence_lives_in_the_assigned_shard",
    f"{EVENTS}.per_tenant_event_partition_also_created_in_assigned_shard",
    "TenantPartitionedEventsTests.Bug_4761_per_tenant_progression_same_shard"
    ".per_tenant_progression_rows_exist_when_two_tenants_share_a_shard",
)
@pytest.mark.parametrize("by_events", [False, True])
async def test_new_tenants_are_shared_out(pool: Pool, by_events: bool) -> None:
    names = [f"tenant{number}" for number in range(8)]
    stream = uuid4()
    async with pool.store(by_events=by_events) as store:
        for tenant in names:
            await write(store, tenant, stream)
        assert isinstance(store.tenancy, DatabasePool)
        shared = await tenants_of(store.tenancy)
        assert set(shared) == set(SHARDS)
        assert set.union(*shared.values()) == set(names)
        assert all(shared.values())
        assert await counts(store.tenancy) == {shard: len(own) for shard, own in shared.items()}
        for shard, own in shared.items():
            assert pool.registered(shard) == sorted(own)
            assert pool.names(shard, like="mt\\_doc\\_note%") == {f"mt_doc_note_{tenant}" for tenant in own}
            assert pool.names(shard, like="mt\\_events%") == (
                {f"mt_events_{tenant}" for tenant in own} if by_events else set()
            )
            assert pool.names(shard, "sequences", "mt\\_events\\_sequence\\_%") == (
                {f"mt_events_sequence_{tenant}" for tenant in own} if by_events else set()
            )
        await store.projection_daemon(QUICK).catch_up()
        for tenant in names:
            async with store.query_session(tenant=tenant) as session:
                assert await session.load(Note, "same") == Note(id="same", text=tenant)
                assert await session.load(Sum, stream) == Sum(id=stream, total=1)
    # The next process finds them where they are, whatever it would choose itself.
    async with pool.store(ExplicitAssignment(), by_events=by_events) as store:
        for tenant in names:
            async with store.query_session(tenant=tenant) as session:
                assert await session.load(Note, "same") == Note(id="same", text=tenant)


@pytest.mark.baseline(
    f"{BASIC}.smallest_assignment_picks_database_with_fewest_tenants",
    f"{BASIC}.mark_database_full_excludes_from_assignment",
    f"{BASIC}.runtime_database_addition",
)
async def test_the_smallest_database(pool: Pool, marten_databases: MartenDatabases) -> None:
    tenancy = pool.tenancy(SmallestDatabase())
    assert [await tenancy.assign(name) for name in "abcd"] == [*SHARDS, "shard_01"]
    await tenancy.mark_full("shard_02")
    assert [await tenancy.assign(name) for name in "ef"] == ["shard_03", "shard_01"]
    await tenancy.add_database("shard_04", marten_databases.new(None))
    assert await tenancy.assign("g") == "shard_04"
    assert await tenancy.assign("a") == "shard_01"
    for shard in (*SHARDS, "shard_04"):
        await tenancy.mark_full(shard)
    with pytest.raises(ConfigurationError, match="all are full"):
        await tenancy.assign("h")
    await tenancy.mark_full("shard_02", is_full=False)
    assert await tenancy.assign("h") == "shard_02"
    with pytest.raises(ConfigurationError, match="no database 'nope'"):
        await tenancy.mark_full("nope")
    with pytest.raises(ConfigurationError, match="no database 'nope'"):
        await tenancy.assign("i", "nope")
    # What is listed stays, also if another process does not name it.
    assert [each.identifier for each in await pool.tenancy(databases={}).databases()] == [*SHARDS, "shard_04"]


async def test_sizes_of_your_own() -> None:
    class ByName(SmallestDatabase):
        async def size_of(self, database: PooledDatabase) -> float:
            return -len(database.identifier)

    databases = [PooledDatabase(name, "", is_full=False, tenant_count=0) for name in ("a", "long", "mid")]
    assert await ByName().choose("acme", databases) == "long"


@pytest.mark.baseline(
    f"{BASIC}.explicit_assignment_throws_for_unknown_tenant",
    f"{BASIC}.explicit_assignment_works_for_pre_assigned_tenant",
    f"{EVENTS}.explicit_AddTenantToShardAsync_provisions_the_event_sequence_too",
    f"{EVENTS}.IDynamicTenantSource_AddTenantAsync_returns_assigned_database_id_and_provisions",
    f"{EVENTS}.IDynamicTenantSource_caller_supplied_overload_assigns_to_named_shard",
    "TenantPartitionedEventsTests.sharded_eager_apply_per_tenant_events"
    ".eager_apply_then_AddTenantToShardAsync_then_append_succeeds",
)
async def test_tenants_that_are_added(pool: Pool) -> None:
    async with pool.store(ExplicitAssignment()) as store:
        await store.apply_all_configured_changes_to_databases()
        with pytest.raises(UnknownTenantError):
            await store.for_tenant("acme")
        assert await store.find_for_tenant("acme") is None
        with pytest.raises(UnknownTenantError):
            await store.add_tenant("acme")
        assert await store.add_tenant("acme", "shard_02") == "shard_02"
        assert await store.add_tenant("acme") == "shard_02"
        assert pool.names("shard_02", "sequences", "%acme") == {"mt_events_sequence_acme"}
        await write(store, "acme", uuid4())


@pytest.mark.baseline(
    f"{REMOVING}.remove_drops_shard_partitions_registry_rows_and_recomputes_tenant_count",
    f"{REMOVING}.remove_is_idempotent_and_a_removed_tenant_can_be_readded_fresh",
    f"{REMOVING}.removing_a_disabled_tenant_still_cleans_its_shard",
    f"{REMOVING}.remove_drops_the_sanitized_partition_for_a_hyphenated_tenant_id",
    f"{REMOVING}.descriptor_reports_each_tenant_exactly_once",
    f"{REMOVING}.usage_descriptor_shrinks_after_RemoveTenantAsync_without_restart",
    f"{REMOVING}.descriptor_shrinks_when_tenant_removed_from_another_store_instance",
)
@pytest.mark.parametrize("tenant", ["acme-corp-42", "Acme Corp", "é"])
async def test_removing_a_tenant(pool: Pool, store: MultiDatabaseStore, tenant: str) -> None:
    assert isinstance(store.tenancy, DatabasePool)
    stream = uuid4()
    for name in (tenant, "stays"):
        await store.add_tenant(name, "shard_01")
        await write(store, name, stream)
    assert {f"mt_events_sequence_{tenant}"} < pool.names("shard_01", "sequences")
    await store.projection_daemon(QUICK).catch_up()
    await store.tenancy.disable(tenant)
    async with pool.store() as other:
        await other.remove_tenant(tenant)
        await other.remove_tenant(tenant)
        await other.remove_tenant("nobody")
    assert await tenants_of(store.tenancy) == {"shard_01": {"stays"}, "shard_02": set(), "shard_03": set()}
    assert await counts(store.tenancy) == {"shard_01": 1, "shard_02": 0, "shard_03": 0}
    assert pool.registered("shard_01") == ["stays"]
    assert all(name.endswith("_stays") for name in pool.names("shard_01", like="mt\\_events%"))
    assert f"mt_events_sequence_{tenant}" not in pool.names("shard_01", "sequences")

    await store.add_tenant(tenant, "shard_01")
    async with store.query_session(tenant=tenant) as session:
        assert await session.load(Note, "same") is None
    await write(store, tenant, stream)
    await store.projection_daemon(QUICK).catch_up()
    async with store.query_session(tenant=tenant) as session:
        assert await session.load(Sum, stream) == Sum(id=stream, total=1)


@pytest.mark.baseline(
    f"{DISABLING}.disabled_tenant_resolution_throws_DisabledTenantException",
    f"{DISABLING}.disabled_tenant_is_filtered_from_FindDatabaseForTenantAsync",
    f"{DISABLING}.auto_assign_on_a_disabled_tenant_throws_DisabledTenantException_not_resurrects",
    f"{DISABLING}.DisableTenantAsync_is_idempotent_for_already_disabled_or_unknown",
    f"{DISABLING}.EnableTenantAsync_restores_resolution_for_a_previously_disabled_tenant",
    f"{DISABLING}.EnableTenantAsync_is_idempotent_for_already_enabled_or_unknown",
    f"{DISABLING}.AllDisabledAsync_returns_only_currently_disabled_tenants",
    f"{DISABLING}.AllDisabledAsync_is_empty_when_no_tenants_are_disabled",
    f"{DISABLING}.explicit_assign_via_AddTenantAsync_with_databaseId_reactivates_a_disabled_tenant",
    f"{REMOVING}.tenant_count_shrinks_on_disable_and_regrows_on_enable",
    f"{REMOVING}.usage_descriptor_shrinks_on_disable_and_regrows_on_enable",
)
async def test_disabled_tenants(store: MultiDatabaseStore) -> None:
    tenancy = store.tenancy
    assert isinstance(tenancy, DatabasePool)
    assert await tenancy.disabled() == []
    stream = uuid4()
    await store.add_tenant("acme", "shard_02")
    await write(store, "acme", stream)
    for _ in range(2):
        await tenancy.disable("acme")
        await tenancy.disable("nobody")
        assert await tenancy.disabled() == ["acme"]
        assert (await counts(tenancy))["shard_02"] == 0
        assert await tenants_of(tenancy) == {shard: set() for shard in SHARDS}
        for refused in (store.for_tenant("acme"), store.find_for_tenant("acme"), store.add_tenant("acme")):
            with pytest.raises(DisabledTenantError):
                await refused
    for _ in range(2):
        await tenancy.enable("acme")
        await tenancy.enable("nobody")
        assert (await tenancy.disabled(), (await counts(tenancy))["shard_02"]) == ([], 1)
    async with store.query_session(tenant="acme") as session:
        assert await session.load(Note, "same") is not None
    await tenancy.disable("acme")
    assert await store.add_tenant("acme", "shard_02") == "shard_02"
    await store.for_tenant("acme")


@pytest.mark.baseline(
    f"{REMOVING}.descriptor_follows_a_tenant_reassigned_to_another_shard",
    "TenantPartitionedEventsTests.Bug_4763_reassign_count_divergence.reassigning_a_tenant_decrements_the_source_shard_count",
)
async def test_another_database_for_a_tenant(store: MultiDatabaseStore) -> None:
    assert isinstance(store.tenancy, DatabasePool)
    await store.add_tenant("mover", "shard_01")
    await write(store, "mover", uuid4())
    await store.add_tenant("mover", "shard_03")
    assert await tenants_of(store.tenancy) == {"shard_01": set(), "shard_02": set(), "shard_03": {"mover"}}
    assert await counts(store.tenancy) == {"shard_01": 0, "shard_02": 0, "shard_03": 1}
    async with store.query_session(tenant="mover") as session:
        assert await session.load(Note, "same") is None  # Its data is not moved.


@pytest.mark.baseline(
    "MultiTenancyTests.Bug_6291_sharded_tenancy_concurrency.concurrent_first_resolutions_build_one_database_per_shard",
    "MultiTenancyTests.Bug_6291_sharded_tenancy_concurrency"
    ".concurrent_first_resolutions_on_a_store_that_has_not_loaded_the_pool_leave_every_shard_usable",
)
async def test_many_new_tenants_at_once(pool: Pool) -> None:
    names = [f"tenant{number}" for number in range(12)]
    async with pool.store() as one, pool.store(SmallestDatabase()) as two:
        await asyncio.gather(*(write(store, tenant, uuid4()) for tenant in names for store in (one, two)))
        assert isinstance(one.tenancy, DatabasePool)
        shared = await tenants_of(one.tenancy)
        assert sorted(tenant for own in shared.values() for tenant in own) == sorted(names)
        assert sum((await counts(one.tenancy)).values()) == len(names)
        for tenant in names:
            for store in (one, two):
                async with store.query_session(tenant=tenant) as session:
                    assert await session.query(Sum).count() == 0
                    assert await session.events.query_all_raw_events().count() == 2


class Fixed(TenantAssignment):
    def __init__(self, choice: str) -> None:
        self.choice = choice
        self.calls = 0

    @override
    async def choose(self, tenant: str, databases: Sequence[PooledDatabase]) -> str | None:
        self.calls += 1
        return self.choice


@pytest.mark.baseline(
    f"{NEVER}.an_assigned_tenant_resolves_to_its_shard_on_a_store_that_has_not_loaded_the_pool",
    f"{NEVER}.an_assigned_tenant_whose_shard_left_the_pool_throws_and_keeps_its_assignment",
    f"{NEVER}.a_new_tenant_is_still_assigned_by_the_strategy",
    f"{NEVER}.two_stores_racing_to_assign_the_same_new_tenant_agree_on_one_shard",
)
async def test_an_assignment_is_final(pool: Pool) -> None:
    await pool.tenancy().pooled_databases()
    choices = Fixed("shard_01"), Fixed("shard_02")
    found = await asyncio.gather(*(pool.tenancy(each, databases={}).provide("acme") for each in choices))
    assert found[0] == found[1]
    assert sum(each.calls for each in choices) == 1
    third = Fixed("shard_03")
    assert (await pool.tenancy(third, databases={}).provide("acme")).identifier == found[0].identifier
    assert third.calls == 0

    with psycopg.connect(pool.main) as connection:
        connection.execute("alter table pool.mt_tenant_assignments drop constraint fk_tenant_assignment_database")
        connection.execute("delete from pool.mt_database_pool where database_id = %s", (found[0].identifier,))
    tenancy = pool.tenancy(third, databases={}, create=False)
    for attempt in (tenancy.provide, tenancy.assign, tenancy.find):
        with pytest.raises(ConfigurationError, match="is not in the pool any more"):
            await attempt("acme")
    assert third.calls == 0


async def test_tenants_with_similar_names(pool: Pool, store: MultiDatabaseStore) -> None:
    stream = uuid4()
    for tenant in ("a-b", "a_b"):
        await store.add_tenant(tenant, "shard_01")
        await write(store, tenant, stream)
    assert pool.names("shard_01", like="mt\\_events%") == {"mt_events_a_b"}
    await store.remove_tenant("a-b")
    assert pool.registered("shard_01") == ["a_b"]
    async with store.query_session(tenant="a_b") as session:
        assert await session.load(Note, "same") == Note(id="same", text="a_b")
        assert len(await session.events.fetch_stream(stream)) == 1
    await store.add_tenant("a-b", "shard_01")
    async with store.query_session(tenant="a-b") as session:
        assert await session.load(Note, "same") is None
        assert await session.events.fetch_stream(stream) == []


async def test_a_missing_sequence_is_made_again(pool: Pool) -> None:
    """Somebody may have been interrupted."""
    async with pool.store() as store:
        shard = await store.add_tenant("acme")
    with psycopg.connect(pool.shards[shard]) as connection:
        connection.execute("drop sequence mt_events_sequence_acme")
    async with pool.store(auto_create=AutoCreate.NONE) as store:
        await write(store, "acme", uuid4())
    assert pool.names(shard, "sequences", "%acme") == {"mt_events_sequence_acme"}


async def test_tables_that_must_be_there(pool: Pool) -> None:
    with pytest.raises(psycopg.errors.UndefinedTable):
        await pool.tenancy(create=False).assign("acme")


@pytest.mark.baseline(
    "TenantPartitionedEventsTests.dynamic_tenant_lifecycle_on_shard_during_daemon"
    ".tenant_added_to_shard_mid_run_is_provisioned_and_catches_up_without_daemon_restart",
    "MultiTenancyTests.Bug_4366_wait_for_non_stale_under_sharded_multitenancy"
    ".wait_for_non_stale_projection_data_does_not_throw_under_sharded_multitenancy",
)
async def test_tenants_that_come_while_the_daemon_runs(store: MultiDatabaseStore) -> None:
    await write(store, "first", uuid4())
    async with store.projection_daemon(QUICK, look_every=timedelta(milliseconds=50)):
        for tenant in ("second", "third", "fourth"):
            stream = uuid4()
            await write(store, tenant, stream)
            for each in await store.databases():
                await each.wait_for_non_stale_projection_data(timedelta(seconds=20))
            async with store.query_session(tenant=tenant) as session:
                assert await session.load(Sum, stream) == Sum(id=stream, total=1)


@pytest.mark.parametrize("tenant", ["o'brien", 'a"b', "back\\slash", "tab\t", "x" * 60])
async def test_names_that_no_partition_can_have(store: MultiDatabaseStore, tenant: str) -> None:
    for attempt in (store.for_tenant, store.add_tenant):
        with pytest.raises(ConfigurationError):
            await attempt(tenant)


def test_wrong_settings(pool: Pool) -> None:
    wrong: list[Callable[[], object]] = [
        lambda: MultiDatabaseStore(pool.tenancy()),
        lambda: MultiDatabaseStore(pool.tenancy(), StoreOptions(tenancy=TenancyStyle.CONJOINED)),
    ]
    for attempt in wrong:
        with pytest.raises(ConfigurationError, match="ManagedTenantPartitions"):
            attempt()


ACROSS = "MultiTenancyTests.query_across_all_sharded_databases"


@pytest.mark.baseline(
    f"{ACROSS}.a_plain_query_reads_every_tenant_on_every_shard",
    f"{ACROSS}.any_tenant_finds_every_tenants_rows_on_every_shard",
    f"{ACROSS}.tenant_is_one_of_in_the_query_still_applies",
    f"{ACROSS}.load_by_id_reads_every_tenant",
    f"{ACROSS}.event_queries_read_every_tenant",
    f"{ACROSS}.tenant_ids_visit_only_the_shards_that_hold_them",
    f"{ACROSS}.tenant_ids_read_only_those_tenants",
    f"{ACROSS}.an_unknown_tenant_id_is_refused_before_any_database_is_queried",
    f"{ACROSS}.no_tenant_ids_is_an_empty_result",
)
async def test_queries_of_all_tenants(pool: Pool) -> None:
    places = {"alpha": "shard_01", "beta": "shard_01", "gamma": "shard_02", "delta": "shard_03"}
    streams = {tenant: uuid4() for tenant in places}
    async with pool.store(ExplicitAssignment()) as store:
        for tenant, shard in places.items():
            await store.add_tenant(tenant, shard)
            async with store.lightweight_session(tenant=tenant) as session:
                session.store(Note(id=tenant, text=tenant))
                session.events.append(streams[tenant], Added(amount=len(tenant)))
                await session.save_changes()

        async def texts(session: QuerySession) -> list[str]:
            return [note.text for note in await session.query(Note).to_list()]

        async def texts_of_all(session: QuerySession) -> list[str]:
            return [note.text for note in await session.query(Note).for_all_tenants().to_list()]

        async def texts_of_two(session: QuerySession) -> list[str]:
            return [note.text for note in await session.query(Note).for_tenants("beta", "delta").to_list()]

        async def one(session: QuerySession) -> list[str]:
            note = await session.load(Note, "gamma")
            return [note.text] if note else []

        async def many(session: QuerySession) -> list[str]:
            return [note.text for note in await session.load_many(Note, list(places))]

        async def events(session: QuerySession) -> list[str]:
            return [event.tenant_id for event in await session.events.query_all_raw_events().to_list()]

        async def data(session: QuerySession) -> list[str]:
            found = await session.events.query_raw_event_data_only(Added).to_list()
            return [str(event.amount) for event in found]

        async def stream_of_beta(session: QuerySession) -> list[str]:
            return [event.tenant_id for event in await session.events.fetch_stream(streams["beta"])]

        async def visited(session: QuerySession) -> list[str]:
            return [session.database or ""]

        every, some = sorted(places), ["alpha", "gamma"]
        for query, of_all, of_some in (
            (texts, every, some),
            (texts_of_all, every, None),
            (texts_of_two, ["beta", "delta"], None),
            (one, ["gamma"], ["gamma"]),
            (many, every, some),
            (events, every, some),
            (data, ["4", "5", "5", "5"], ["5", "5"]),
            (stream_of_beta, ["beta"], []),
            (visited, ["shard_01", "shard_02", "shard_03"], ["shard_01", "shard_02"]),
        ):
            assert sorted(await store.query_across_databases(query)) == of_all
            if of_some is not None:
                assert sorted(await store.query_across_databases(query, tenants=some)) == of_some
            assert await store.query_across_databases(query, tenants=[]) == []

        queried = list[QuerySession]()

        async def never(session: QuerySession) -> list[str]:
            queried.append(session)
            return []

        with pytest.raises(UnknownTenantError, match="nobody"):
            await store.query_across_databases(never, tenants=["alpha", "nobody"])
        assert queried == []


class Label(RootModel[str], frozen=True):
    pass


class CaseNumber(RootModel[str], frozen=True):
    pass


class CaseOpened(BaseModel):
    number: str


class Case(BaseModel):
    id: UUID
    number: Annotated[CaseNumber | None, NaturalKey()] = None

    @natural_key_source
    @applies
    def opened(self, event: CaseOpened) -> None:
        self.number = CaseNumber(event.number)


@pytest.mark.baseline(
    "TenantPartitionedEventsTests.removing_a_tagged_tenant_from_its_shard"
    ".removing_a_tenant_takes_its_tag_rows_and_leaves_another_tenants_alone",
    "TenantPartitionedEventsTests.removing_a_tenant_with_natural_keys_from_its_shard"
    ".removing_a_tenant_takes_its_natural_keys_and_leaves_another_tenants_alone",
)
async def test_removing_a_tenant_leaves_its_neighbour(pool: Pool) -> None:
    """Both are in the same database, with the same tag and the same natural key."""
    store = pool.store()
    store.events.register_tag(Label, "label")
    store.projections.snapshot(Case, SnapshotLifecycle.INLINE)

    def rows(table: str) -> list[str]:
        with psycopg.connect(pool.shards["shard_01"]) as connection:
            query = sql.SQL("select tenant_id::text from {} order by 1").format(sql.Identifier(table))
            return [tenant for (tenant,) in connection.execute(query).fetchall()]

    async with store:
        cases = {}
        for tenant in ("removed", "survivor"):
            await store.add_tenant(tenant, "shard_01")
            cases[tenant] = uuid4()
            async with store.lightweight_session(tenant=tenant) as session:
                session.events.append(cases[tenant], NewEvent(CaseOpened(number="CASE-1"), tags=[Label("probe")]))
                await session.save_changes()
        tables = ("mt_event_tag_label", "mt_natural_key_case")
        assert [rows(table) for table in tables] == [["removed", "survivor"]] * 2
        await store.remove_tenant("removed")
        assert [rows(table) for table in tables] == [["survivor"]] * 2
        assert not pool.names("shard_01", like="mt_events_removed")
        async with store.query_session(tenant="survivor") as query:
            assert len(await query.events.fetch_stream(cases["survivor"])) == 1
            assert await query.events.fetch_latest(Case, CaseNumber("CASE-1")) == Case(
                id=cases["survivor"], number=CaseNumber("CASE-1")
            )
