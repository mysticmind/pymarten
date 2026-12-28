"""The tables that name the databases of tenants, and what is known about these databases."""

from dataclasses import replace
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DaemonMode,
    DatabasePool,
    DatabaseTable,
    DisabledTenantError,
    ManagedTenantPartitions,
    MultiDatabaseStore,
    SingleServer,
    SnapshotLifecycle,
    StoreOptions,
    TenancyStyle,
    applies,
)
from tests.database import MartenDatabases
from tests.integration.test_database_pool import QUICK, Pool

TENANCY = "MultiTenancyTests"
MASTER = f"{TENANCY}.master_table_tenancy_auto_create_override"
SHARDED = f"{TENANCY}.sharded_tenancy_auto_create_override"
LOOKUP = f"{TENANCY}.sharded_database_id_lookup_does_not_provision"


class Made(BaseModel):
    pass


class Tally(BaseModel):
    id: UUID
    count: int = 0

    @applies
    def made(self, _: Made) -> None:
        self.count += 1


def assignments(pool: Pool) -> list[tuple[Any, ...]]:
    with psycopg.connect(pool.main) as connection:
        return connection.execute("select tenant_id, database_id from pool.mt_tenant_assignments").fetchall()


@pytest.mark.baseline(
    f"{MASTER}.create_only_on_the_tenancy_is_not_overruled_by_a_create_or_update_store",
    f"{MASTER}.create_or_update_on_the_tenancy_migrates_the_master_table_when_the_store_is_create_only",
    f"{SHARDED}.create_only_on_the_tenancy_is_not_overruled_by_a_create_or_update_store",
    f"{SHARDED}.create_or_update_on_the_tenancy_migrates_the_pool_tables_when_the_store_is_create_only",
)
@pytest.mark.parametrize("pooled", [False, True])
@pytest.mark.parametrize("create", [False, True])
async def test_the_store_does_not_decide_about_the_table(
    marten_databases: MartenDatabases, *, pooled: bool, create: bool
) -> None:
    """An earlier version of Marten has made the table, without the column `disabled`."""
    main = marten_databases.new(None)
    table = "mt_tenant_assignments" if pooled else "mt_tenant_databases"

    def tenancy(*, create: bool) -> DatabasePool | DatabaseTable:
        return (DatabasePool if pooled else DatabaseTable)(main, schema="tenants", create=create)

    await tenancy(create=True).databases()
    where = sql.Identifier("tenants", table)
    with psycopg.connect(main) as connection:
        connection.execute(sql.SQL("alter table {} drop column disabled").format(where))

    policy = AutoCreate.CREATE_ONLY if create else AutoCreate.CREATE_OR_UPDATE
    chosen = tenancy(create=create)
    options = StoreOptions(
        auto_create=policy, tenancy=TenancyStyle.CONJOINED, partition_tenants=ManagedTenantPartitions(schema="parts")
    )
    async with MultiDatabaseStore(chosen, options) as store:
        if create:
            assert await store.databases() == []
            assert await chosen.disabled() == []
        else:
            with pytest.raises(psycopg.errors.UndefinedColumn):
                await store.databases()
    with psycopg.connect(main) as connection:
        query = "select 1 from information_schema.columns where table_name = %s and column_name = 'disabled'"
        assert bool(connection.execute(query, (table,)).fetchone()) == create


@pytest.mark.baseline(
    f"{LOOKUP}.a_shard_database_id_resolves_to_that_shard_before_the_pool_is_read",
    f"{LOOKUP}.a_shard_database_id_resolves_on_a_store_that_did_not_seed_the_pool",
    f"{LOOKUP}.daemon_for_a_shard_database_id_runs_against_that_shard_and_registers_no_tenant",
    f"{TENANCY}.using_bucketed_database_sharding_and_document_partitioning.describes_the_configured_shard_databases",
)
@pytest.mark.parametrize("knows_the_pool", [True, False])
async def test_the_databases_of_a_pool_are_no_tenants(
    marten_databases: MartenDatabases, *, knows_the_pool: bool
) -> None:
    pool = Pool(marten_databases)
    if not knows_the_pool:
        await pool.tenancy().databases()
    tenancy = pool.tenancy() if knows_the_pool else pool.tenancy(databases={})
    options = pool.store().options
    async with MultiDatabaseStore(tenancy, options) as store:
        store.projections.snapshot(Tally, SnapshotLifecycle.ASYNC)
        found = {each.database: each for each in await store.databases()}
        assert found.keys() == pool.shards.keys()
        async with store.projection_daemon(QUICK) as daemon:
            assert daemon.daemons.keys() == pool.shards.keys()
            assert daemon.daemons["shard_02"].is_started
        for name, conninfo in pool.shards.items():
            with psycopg.connect(conninfo) as connection:
                assert connection.info.dbname in found[name].uri
            assert pool.names(name) == set()
    assert assignments(pool) == []


@pytest.mark.baseline(
    f"{TENANCY}.sharded_tenancy_soft_delete_tests"
    ".lifecycle_works_through_the_store_agnostic_dynamic_tenant_source_interface"
)
async def test_the_life_of_a_tenant_in_a_pool(marten_databases: MartenDatabases) -> None:
    pool = Pool(marten_databases)
    tenancy = pool.tenancy()
    async with MultiDatabaseStore(tenancy, pool.store().options) as store:
        home = await store.add_tenant("acme")
        assert assignments(pool) == [("acme", home)]
        await tenancy.disable("acme")
        assert await tenancy.disabled() == ["acme"]
        with pytest.raises(DisabledTenantError):
            await store.for_tenant("acme")
        await tenancy.enable("acme")
        assert await tenancy.disabled() == []
        assert (await store.for_tenant("acme")).database == home
        await store.remove_tenant("acme")
        assert (await tenancy.disabled(), assignments(pool)) == ([], [])


@pytest.mark.baseline(
    f"{TENANCY}.SingleServerMultiTenancyTests.build_description",
    f"{TENANCY}.using_database_per_tenant.should_not_meaning_ful_exception_when_tenant_id_is_missing",
)
async def test_the_databases_of_a_server(marten_databases: MartenDatabases) -> None:
    prefix = f"server_{uuid4().hex[:8]}"
    one, two, own = (f"{prefix}_{name}" for name in ("one", "two", "own"))
    server = SingleServer(marten_databases.empty(), {one: ["t1", "t2", "t3"], two: ["t4", "t5"]}, tenants=[own])
    planned = {each.identifier: set(each.tenants) for each in await server.planned()}
    assert planned == {one: {"t1", "t2", "t3"}, two: {"t4", "t5"}, own: {own}}
    assert not any(each.exists for each in await server.planned())
    async with MultiDatabaseStore(server, StoreOptions()) as store:
        with pytest.raises(TypeError, match="'tenant'"):
            async with store.lightweight_session():  # type: ignore[call-arg]
                pass


class Count(BaseModel):
    id: UUID
    made: int = 0

    @applies
    def on_made(self, _: Made) -> None:
        self.made += 1


@pytest.mark.baseline(
    "TenantPartitionedEventsTests.multi_node_hotcold_sharded_partitioned_events"
    ".two_hotcold_nodes_own_whole_shard_databases_with_per_tenant_fan_out"
)
async def test_each_database_of_a_pool_belongs_to_one_process(marten_databases: MartenDatabases) -> None:
    pool = Pool(marten_databases)
    homes = {"shard_01": {"a1": 5, "a2": 3}, "shard_02": {"b1": 4, "b2": 6}}
    heights = {tenant: count for tenants in homes.values() for tenant, count in tenants.items()}

    def process() -> MultiDatabaseStore:
        store = MultiDatabaseStore(pool.tenancy(), pool.store().options)
        store.projections.snapshot(Tally, SnapshotLifecycle.ASYNC)
        store.projections.snapshot(Count, SnapshotLifecycle.ASYNC)
        return store

    hot, stream = replace(QUICK, mode=DaemonMode.HOT_COLD), uuid4()
    async with process() as one, process() as two:
        for shard, tenants in homes.items():
            for tenant, count in tenants.items():
                await one.add_tenant(tenant, shard)
                async with one.lightweight_session(tenant=tenant) as session:
                    session.events.start_stream(stream, *(Made() for _ in range(count)))
                    await session.save_changes()
        async with one.projection_daemon(hot) as first, two.projection_daemon(hot) as second:
            for shard, tenants in homes.items():
                store = await one.for_tenant(min(tenants))
                await store.wait_for_non_stale_projection_data(timedelta(seconds=30))
                running = [sorted(each.daemons[shard].running) for each in (first, second)]
                everything = [f"{name}:All:{tenant}" for name in ("Count", "Tally") for tenant in sorted(tenants)]
                assert sorted(running) == [[], everything]
                progress = {each.name: each.sequence for each in await store.projection_progress()}
                for tenant in tenants:
                    assert progress[f"Tally:All:{tenant}"] == progress[f"HighWaterMark:{tenant}"] == heights[tenant]
                assert not {"Tally:All", "Count:All"} & progress.keys()
        for tenant, count in heights.items():
            async with one.query_session(tenant=tenant) as query:
                assert await query.load(Tally, stream) == Tally(id=stream, count=count)
                assert await query.load(Count, stream) == Count(id=stream, made=count)
