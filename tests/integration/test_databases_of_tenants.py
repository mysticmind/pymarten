"""Work on the databases of tenants: loading, rebuilding, exporting, and looking without creating anything."""

from collections.abc import AsyncIterator
from pathlib import Path
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DatabaseTable,
    DocumentStore,
    ExplicitAssignment,
    ManagedTenantPartitions,
    MultiDatabaseStore,
    Query,
    QuerySession,
    SingleServer,
    SnapshotLifecycle,
    StaticDatabases,
    StoreOptions,
    StreamIdentity,
    TenancyStyle,
    UnknownTenantError,
    applies,
    fields,
)
from tests.database import MartenDatabases
from tests.integration.test_database_pool import Pool

TENANCY = "MultiTenancyTests"
OPTIONS = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)


class User(BaseModel):
    id: UUID
    name: str


class Made(BaseModel):
    pass


class Tally(BaseModel):
    id: UUID
    count: int = 0

    @applies
    def on_made(self, _: Made) -> None:
        self.count += 1


class KeyedTally(BaseModel):
    id: str
    count: int = 0

    @applies
    def on_made(self, _: Made) -> None:
        self.count += 1


@pytest.fixture
async def store(marten_databases: MartenDatabases) -> AsyncIterator[MultiDatabaseStore]:
    databases = {name: (marten_databases.new(None), tenants) for name, tenants in (("ab", ["a", "b"]), ("c", ["c"]))}
    async with MultiDatabaseStore(StaticDatabases(databases), OPTIONS) as store:
        store.documents.register(User)
        yield store


STORAGE = f"{TENANCY}.DocumentStore_IMartenStorage_implementation"


@pytest.mark.baseline(
    f"{STORAGE}.all_objects",
    f"{STORAGE}.to_database_script",
    f"{STORAGE}.can_write_creation_script_to_file",
    f"{STORAGE}.can_find_the_database_by_identifier",
    f"{STORAGE}.find_database_by_tenant_id",
    f"{STORAGE}.apply_all_changes",
    f"{STORAGE}.all_databases_can_return",
)
async def test_the_schema_of_each_database(store: MultiDatabaseStore, tmp_path: Path) -> None:
    applied = await store.apply_all_configured_changes_to_databases()
    assert applied.keys() == {"ab", "c"}
    databases = await store.databases()
    assert sorted(str(each.database) for each in databases) == ["ab", "c"]
    for each in databases:
        await each.storage.assert_database_matches_configuration()
        script = await each.storage.to_database_script()
        assert "mt_doc_user" in script
        await each.storage.write_migration_file(tmp_path / f"{each.database}.sql")
    assert (await store.for_tenant("a")).database == (await store.for_tenant("b")).database == "ab"


SEEDING = f"{TENANCY}.master_table_multi_tenancy_seeding"


@pytest.mark.baseline(
    f"{SEEDING}.add_application_name_to_connections",
    f"{SEEDING}.can_be_immediately_using_tenant_databases_that_were_seeded",
)
async def test_loading_into_the_databases_of_a_table(marten_databases: MartenDatabases) -> None:
    table = DatabaseTable(marten_databases.new(None), "tenants")
    for tenant in ("three", "four"):
        await table.add(tenant, make_conninfo(marten_databases.new(None), application_name="Sample"))
    users = {tenant: [User(id=uuid4(), name=tenant) for _ in range(20)] for tenant in ("three", "four")}
    async with MultiDatabaseStore(table, OPTIONS) as store:
        for tenant, own in users.items():
            await (await store.for_tenant(tenant)).bulk_insert(own, tenant=tenant)
        for tenant, own in users.items():
            async with store.query_session(tenant=tenant) as session:
                found = await session.query(User).to_list()
                assert {user.id for user in found} == {user.id for user in own}
                assert await session.query_rows(str, t"select current_setting('application_name')") == ["Sample"]


REBUILD = f"{TENANCY}.rebuild_single_stream_tenant_overloads"


async def rebuild(store: DocumentStore, model: type[Tally | KeyedTally], streams: dict[str, UUID | str]) -> None:
    """Spoil the documents of all tenants, and repair one after the other."""
    store.projections.snapshot(model, SnapshotLifecycle.INLINE)
    for tenant, stream in streams.items():
        async with store.lightweight_session(tenant=tenant) as session:
            session.events.append(stream, Made(), Made())
            await session.save_changes()
            session.store(model.model_validate({"id": stream, "count": 99}))
            await session.save_changes()

    async def counts() -> list[int]:
        result = []
        for tenant, stream in streams.items():
            async with store.query_session(tenant=tenant) as session:
                document = await session.load(model, stream)
                assert document is not None
                result.append(document.count)
        return result

    assert await counts() == [99, 99]
    first, second = streams.items()
    await store.rebuild_single_stream(model, first[1], tenant=first[0])
    assert await counts() == [2, 99]
    await store.rebuild_single_stream(model, second[1], tenant=second[0])
    assert await counts() == [2, 2]


@pytest.mark.baseline(f"{REBUILD}.conjoined_rebuild_by_guid_with_tenant_id")
async def test_rebuilding_a_stream_of_one_tenant(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, tenancy=TenancyStyle.CONJOINED)
    async with DocumentStore(marten_databases.new(None), options) as store:
        same = uuid4()
        await rebuild(store, Tally, {"a": same, "b": same})


@pytest.mark.baseline(f"{REBUILD}.conjoined_rebuild_by_string_key_with_tenant_id")
async def test_rebuilding_a_stream_with_a_key(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        tenancy=TenancyStyle.CONJOINED,
        stream_identity=StreamIdentity.STRING,
    )
    async with DocumentStore(marten_databases.new(None), options) as store:
        await rebuild(store, KeyedTally, {"a": "same", "b": "same"})


@pytest.mark.baseline(f"{REBUILD}.per_database_rebuild_by_string_key_with_tenant_id")
async def test_rebuilding_a_stream_in_one_database(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, stream_identity=StreamIdentity.STRING)
    databases = {tenant: (marten_databases.new(None), [tenant]) for tenant in ("a", "b")}
    async with MultiDatabaseStore(StaticDatabases(databases), options) as store:
        store.projections.snapshot(KeyedTally, SnapshotLifecycle.INLINE)
        for tenant in databases:
            async with store.lightweight_session(tenant=tenant) as session:
                session.events.append("same", Made())
                await session.save_changes()
                session.store(KeyedTally(id="same", count=99))
                await session.save_changes()
        await (await store.for_tenant("a")).rebuild_single_stream(KeyedTally, "same", tenant="a")
        for tenant, count in (("a", 1), ("b", 99)):
            async with store.query_session(tenant=tenant) as session:
                assert await session.load(KeyedTally, "same") == KeyedTally(id="same", count=count)


SINGLE = f"{TENANCY}.single_server_explorer_does_not_provision"


@pytest.mark.baseline(
    f"{SINGLE}.explorer_status_read_does_not_create_a_database_for_an_unknown_tenant",
    f"{TENANCY}.single_server_tenant_lookup_without_provisioning"
    ".tenants_by_database_lists_the_configured_tenants_without_creating_a_database",
)
async def test_looking_creates_no_database(marten_databases: MartenDatabases) -> None:
    server, prefix = marten_databases.empty(), f"look_{uuid4().hex[:8]}"
    tenancy = SingleServer(server, {f"{prefix}_shared": ["acme", "globex"]}, tenants=[f"{prefix}_own"])
    async with MultiDatabaseStore(tenancy, OPTIONS) as store:
        planned = {each.identifier: (each.tenants, each.exists) for each in await tenancy.planned()}
        assert planned == {
            f"{prefix}_shared": (frozenset({"acme", "globex"}), False),
            f"{prefix}_own": (frozenset({f"{prefix}_own"}), False),
        }
        assert await store.databases(create=False) == []
        assert await store.find_for_tenant(f"{prefix}_unknown") is None
    with psycopg.connect(server) as connection:
        found = connection.execute("select from pg_database where datname like %s", (f"{prefix}%",))
        assert found.rowcount == 0


def holders(pool: Pool, tenant: str) -> list[str]:
    """The databases that have partitions for a tenant."""
    result = []
    for shard, conninfo in pool.shards.items():
        with psycopg.connect(conninfo) as connection:
            row = connection.execute("select to_regclass('tenants.mt_tenant_partitions') is not null").fetchone()
        if row == (True,) and tenant in pool.registered(shard):
            result.append(shard)
    return result


SHARDED = f"{TENANCY}.sharded_explorer_does_not_provision"
LOOKUP = f"{TENANCY}.sharded_database_id_lookup_does_not_provision"


@pytest.mark.baseline(
    f"{SHARDED}.explorer_status_read_does_not_assign_an_unknown_tenant",
    f"{SHARDED}.explorer_status_read_throws_for_an_unknown_tenant",
    f"{SHARDED}.explorer_status_read_still_resolves_a_genuinely_assigned_tenant",
    f"{LOOKUP}.an_unknown_tenant_id_is_still_assigned_to_a_shard",
    f"{LOOKUP}.an_assigned_tenant_still_resolves_to_its_own_shard_on_a_cold_store",
)
async def test_looking_assigns_no_tenant(marten_databases: MartenDatabases) -> None:
    pool = Pool(marten_databases)
    async with pool.store() as store:
        assert await store.find_for_tenant("unknown") is None
        assert await store.tenancy.find("unknown") is None
        assert holders(pool, "unknown") == []
        await store.add_tenant("known", "shard_02")
        found = await store.find_for_tenant("known")
        assert found is not None
        assert (found.database, await found.projection_progress()) == ("shard_02", [])
    async with pool.store() as cold:
        assert (await cold.for_tenant("known")).database == "shard_02"
        assigned = (await cold.for_tenant("unknown")).database
        located = await cold.tenancy.find("unknown")
        assert located is not None
        assert located.identifier == assigned
        assert holders(pool, "unknown") == [assigned]
    async with pool.store(ExplicitAssignment()) as strict:
        with pytest.raises(UnknownTenantError):
            await strict.for_tenant("other")


@pytest.mark.baseline(
    f"{TENANCY}.query_across_all_sharded_databases"
    ".compiled_queries_read_every_tenant_without_changing_ordinary_sessions"
)
async def test_the_same_query_for_one_tenant_and_for_all(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, tenancy=TenancyStyle.CONJOINED)

    def named(session: QuerySession, name: str) -> Query[User]:
        return session.query(User).where(fields(User).name == name)

    databases = {"x": (marten_databases.new(None), ["alpha", "delta"]), "y": (marten_databases.new(None), ["other"])}
    async with MultiDatabaseStore(StaticDatabases(databases), options) as store:
        async with store.lightweight_session(tenant="delta") as writing:
            writing.store(user := User(id=uuid4(), name="delta"))
            await writing.save_changes()

        async def everywhere(session: QuerySession) -> list[User]:
            return list(await named(session, "delta").to_list())

        async def in_one(tenant: str) -> list[User]:
            async with store.query_session(tenant=tenant) as session:
                return await everywhere(session)

        for _ in range(2):
            assert await in_one("alpha") == []
            assert await store.query_across_databases(everywhere) == [user]
            assert await in_one("delta") == [user]


@pytest.mark.baseline(f"{TENANCY}.marten_managed_tenant_id_partitioning.should_not_build_storage_for_live_aggregations")
async def test_live_aggregates_have_no_table(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        tenancy=TenancyStyle.CONJOINED,
        partition_tenants=ManagedTenantPartitions(schema="tenants"),
    )
    conninfo = marten_databases.new(None)
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(User)
        await store.storage.add_tenants(["a1", "a2"])
        stream = uuid4()
        async with store.lightweight_session(tenant="a1") as session:
            session.events.append(stream, Made(), Made())
            await session.save_changes()
            assert await session.events.aggregate_stream(Tally, stream) == Tally(id=stream, count=2)
        await store.storage.apply_all_configured_changes_to_database()
        await store.storage.assert_database_matches_configuration()
    with psycopg.connect(conninfo) as connection:
        tables = connection.execute("select to_regclass('mt_doc_user') is null, to_regclass('mt_doc_tally') is null")
        assert tables.fetchone() == (False, True)


@pytest.mark.baseline(
    f"{SINGLE}.explorer_status_read_still_resolves_a_registered_tenant",
    f"{SINGLE}.explorer_status_read_throws_for_an_unknown_tenant",
    f"{TENANCY}.using_static_database_multitenancy.creates_databases_from_apply",
    f"{TENANCY}.single_server_command_line_database_creation.resource_setup_on_startup_creates_the_tenant_database",
)
async def test_applying_the_schema_creates_the_databases(marten_databases: MartenDatabases) -> None:
    server, prefix = marten_databases.empty(), f"apply_{uuid4().hex[:8]}"
    shared, own = f"{prefix}_shared", f"{prefix}_own"
    try:
        async with MultiDatabaseStore(
            SingleServer(server, {shared: ["acme", "globex"]}, tenants=[own]), OPTIONS
        ) as store:
            store.documents.register(User)
            assert (await store.apply_all_configured_changes_to_databases()).keys() == {shared, own}
            for tenant in ("globex", own):
                found = await store.find_for_tenant(tenant)
                assert found is not None
                await found.storage.assert_database_matches_configuration()
                assert await found.projection_statuses() == []
            assert await store.find_for_tenant(f"{prefix}_unknown") is None
        with psycopg.connect(server) as connection:
            query = "select datname::text from pg_database where datname like %s order by 1"
            assert connection.execute(query, (f"{prefix}%",)).fetchall() == [(own,), (shared,)]
    finally:
        with psycopg.connect(server, autocommit=True) as connection:
            for name in (shared, own):
                connection.execute(sql.SQL("drop database if exists {} with (force)").format(sql.Identifier(name)))


@pytest.mark.baseline(
    f"{TENANCY}.sharded_tenancy_remove_lifecycle_tests.RemoveMartenManagedTenantsAsync_routes_to_the_sharded_removal_path"
)
async def test_a_removed_tenant_is_nowhere(marten_databases: MartenDatabases) -> None:
    pool = Pool(marten_databases)
    async with pool.store() as store:
        await store.add_tenant("gone", "shard_03")
        assert holders(pool, "gone") == ["shard_03"]
        await store.remove_tenant("gone")
        assert await store.find_for_tenant("gone") is None
        assert holders(pool, "gone") == []
        assert all("gone" not in each.tenants for each in await store.tenancy.databases())
