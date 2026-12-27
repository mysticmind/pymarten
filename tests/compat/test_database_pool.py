"""A pool of databases that .NET and Python share."""

from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest

from pymarten import (
    AutoCreate,
    DatabasePool,
    DisabledTenantError,
    ManagedTenantPartitions,
    MultiDatabaseStore,
    SnapshotLifecycle,
    StoreOptions,
    TenancyStyle,
)
from pymarten.npgsql import to_npgsql
from tests.compat.bridge import DotnetMarten
from tests.compat.test_databases import Berth
from tests.compat.test_tenant_events import Heap, Heaped
from tests.compliance.test_databases import QUICK
from tests.database import MartenDatabases

TENANTS = [*(f"tenant{number}" for number in range(9)), "acme-corp-42", "Acme", "é", "a b"]

TABLES = """
select table_name, column_name, data_type, is_nullable, column_default from information_schema.columns
where table_schema = 'pool' order by table_name, ordinal_position
"""
CONSTRAINTS = """
select conname, pg_get_constraintdef(oid) from pg_constraint
where connamespace = 'pool'::regnamespace and contype <> 'n' order by 1
"""
PARTITIONS = r"""
select c.relname::text, pg_get_expr(c.relpartbound, c.oid) from pg_class c where c.relispartition and c.relkind = 'r'
and c.relname not like 'mt\_doc\_heap%'  -- .NET creates this when it first needs it.
union all select sequencename::text, '' from pg_sequences union all
select 'tenant ' || partition_value, partition_suffix from parts.mt_tenant_partitions order by 1
"""

type Rows = list[tuple[Any, ...]]


def rows(conninfo: str, query: str) -> Rows:
    with psycopg.connect(conninfo) as connection:
        return connection.execute(query).fetchall()


class Shared:
    """Databases that both use."""

    def __init__(self, dotnet_marten: DotnetMarten, databases: MartenDatabases, *, by_events: bool) -> None:
        self._dotnet = dotnet_marten
        self.main = databases.new(None)
        self.shards = {name: databases.new(None) for name in ("s1", "s2", "s3")}
        self.stream = uuid4()
        self.options = StoreOptions(
            auto_create=AutoCreate.CREATE_OR_UPDATE,
            tenancy=TenancyStyle.CONJOINED,
            partition_tenants=ManagedTenantPartitions(schema="parts"),
            partition_events_by_tenant=by_events,
        )

    def dotnet(self, start: str, *tenants: str) -> dict[str, Any]:
        return self._dotnet(
            "shards",
            self.main,
            self.options,
            stream=self.stream,
            start=start,
            taken=",".join(tenants) or None,
            setup=[f"{name}|{to_npgsql(conninfo)}" for name, conninfo in self.shards.items()],
            inline=self.options.partition_events_by_tenant,
            number=0,
        )

    def pool(self) -> DatabasePool:
        return DatabasePool(self.main, self.shards, schema="pool")

    def store(self) -> MultiDatabaseStore:
        store = MultiDatabaseStore(self.pool(), self.options)
        store.events.register(Heaped)
        store.documents.register(Berth)
        store.projections.snapshot(Heap, SnapshotLifecycle.ASYNC)
        return store

    def assignments(self) -> dict[str, str]:
        return dict(rows(self.main, "select tenant_id, database_id from pool.mt_tenant_assignments"))

    def partitions(self) -> dict[str, Rows]:
        return {name: rows(conninfo, PARTITIONS) for name, conninfo in self.shards.items()}


async def append(store: MultiDatabaseStore, stream: UUID, *tenants: str) -> None:
    for tenant in tenants:
        async with store.lightweight_session(tenant=tenant) as session:
            session.store(Berth(id="one"))
            session.events.append(stream, Heaped(by=1))
            await session.save_changes()


async def load(store: MultiDatabaseStore, stream: UUID, *tenants: str) -> dict[str, Any]:
    result = {}
    for tenant in tenants:
        async with store.query_session(tenant=tenant) as session:
            berth, heap = await session.load(Berth, "one"), await session.load(Heap, stream)
            events = await session.events.fetch_stream(stream)
            result[tenant] = [berth and berth.id, heap and heap.total, len(events)]
    return result


@pytest.fixture(params=[False, True], ids=["documents", "events"])
def shared(request: pytest.FixtureRequest, dotnet_marten: DotnetMarten, marten_databases: MartenDatabases) -> Shared:
    return Shared(dotnet_marten, marten_databases, by_events=request.param)


async def test_the_same_tables(dotnet_marten: DotnetMarten, marten_databases: MartenDatabases) -> None:
    theirs, ours = (Shared(dotnet_marten, marten_databases, by_events=True) for _ in range(2))
    # With one open database there is no choice, so both must come to the same.
    for each in (theirs, ours):
        for name in ("s2", "s3"):
            await each.pool().mark_full(name)
    assert set(theirs.dotnet("find", *TENANTS).values()) == {"s1"}
    theirs.dotnet("append", *TENANTS)
    async with ours.store() as store:
        await append(store, ours.stream, *TENANTS)
        assert set(ours.assignments().values()) == {"s1"}
    for query in (TABLES, CONSTRAINTS):
        assert rows(ours.main, query) == rows(theirs.main, query)
    assert rows(ours.shards["s1"], PARTITIONS) == rows(theirs.shards["s1"], PARTITIONS)


async def test_dotnet_makes_the_tables(dotnet_marten: DotnetMarten, marten_databases: MartenDatabases) -> None:
    theirs, ours = (Shared(dotnet_marten, marten_databases, by_events=True) for _ in range(2))
    theirs.dotnet("find", "acme")
    await ours.pool().assign("acme")
    for query in (TABLES, CONSTRAINTS):
        assert rows(ours.main, query) == rows(theirs.main, query)


@pytest.mark.parametrize("dotnet_first", [False, True], ids=["python", "dotnet"])
async def test_tenants_are_shared(shared: Shared, dotnet_first: bool) -> None:
    stream = shared.stream
    async with shared.store() as store:
        if dotnet_first:
            shared.dotnet("append", *TENANTS)
        else:
            await append(store, stream, *TENANTS)
        assigned = shared.assignments()
        assert set(assigned) == set(TENANTS)
        assert set(assigned.values()) == set(shared.shards)
        assert shared.dotnet("find", *TENANTS) == assigned
        assert {tenant: await store.tenancy.find(tenant) is not None for tenant in TENANTS} == dict.fromkeys(
            TENANTS, True
        )
        before = shared.partitions()
        # The other one goes on, and changes nothing about the partitions.
        if dotnet_first:
            await append(store, stream, *TENANTS)
            await store.projection_daemon(QUICK).catch_up()
        else:
            shared.dotnet("append", *TENANTS)
            shared.dotnet("daemon")
        assert shared.assignments() == assigned
        assert shared.partitions() == before
        assert await load(store, stream, *TENANTS) == {tenant: ["one", 2, 2] for tenant in TENANTS}
        assert shared.dotnet("load", *TENANTS) == {tenant: ["one", 2, 2] for tenant in TENANTS}


async def test_tenants_are_disabled_and_removed(shared: Shared) -> None:
    pool = shared.pool()
    async with shared.store() as store:
        await append(store, shared.stream, "Acme", "acme-corp-42", "stays")
        shared.dotnet("disable", "Acme")
        with pytest.raises(DisabledTenantError):
            await pool.find("Acme")
        await pool.disable("stays")
        assert shared.dotnet("find", "Acme", "stays") == dict.fromkeys(("Acme", "stays"), "DisabledTenantException")
        shared.dotnet("enable", "stays")
        assert await pool.disabled() == ["Acme"]

        shared.dotnet("remove", "acme-corp-42")
        await store.remove_tenant("Acme")
        assert set(shared.assignments()) == {"stays"}
        assert [each.tenant_count for each in await pool.pooled_databases()].count(1) == 1
        left = [name for found in shared.partitions().values() for name, _ in found]
        assert not [name for name in left if "acme" in name.lower()]
        assert [name for name in left if name.endswith("stays")]

        # Both start again from nothing.
        await store.tenancy.databases()
        await append(store, shared.stream, "acme-corp-42")
        shared.dotnet("append", "Acme")
        assert {tenant: found[2] for tenant, found in shared.dotnet("load", "Acme", "acme-corp-42").items()} == {
            "Acme": 1,
            # .NET only drops partitions, so events outside of them are still there. Python deletes them.
            "acme-corp-42": 1 if shared.options.partition_events_by_tenant else 2,
        }


async def test_a_full_database(shared: Shared) -> None:
    shared.dotnet("full", "s1", "s3")
    pool = shared.pool()
    assert [each.identifier for each in await pool.pooled_databases() if each.is_full] == ["s1", "s3"]
    assert {await pool.assign(tenant) for tenant in TENANTS} == {"s2"}
    await pool.mark_full("s2")
    shared.dotnet("assign", "chosen=s3")
    assert await pool.assign("chosen") == "s3"
