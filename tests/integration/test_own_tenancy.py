"""A way of finding databases that the application has written: tenants are spread by a hash of their names."""

from collections.abc import AsyncIterator, Sequence
from datetime import timedelta
from typing import override
from zlib import crc32

import psycopg
import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    HashPartitions,
    Metadata,
    MultiDatabaseStore,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    Tenancy,
    TenancyStyle,
    TenantDatabase,
    applies,
    fields,
)
from tests.database import MartenDatabases

SHARDING = "MultiTenancyTests.using_bucketed_database_sharding_and_document_partitioning"
TENANTS = [f"tenant_{number}" for number in range(12)]
PARTITIONS = ["h000", "h001", "h002"]


class Buckets(Tenancy):
    """Many buckets, so that some of them can move when there is another database."""

    def __init__(self, conninfos: Sequence[str], buckets: int = 32) -> None:
        self._databases = [TenantDatabase(f"shard_{i}", dsn, frozenset()) for i, dsn in enumerate(conninfos)]
        self._buckets = buckets

    def database_of(self, tenant: str) -> TenantDatabase:
        return self._databases[crc32(tenant.encode()) % self._buckets * len(self._databases) // self._buckets]

    @override
    async def find(self, tenant: str) -> TenantDatabase | None:
        return self.database_of(tenant)

    @override
    async def databases(self) -> Sequence[TenantDatabase]:
        return self._databases

    @override
    def holds(self, identifier: str, tenant: str) -> bool:
        return self.database_of(tenant).identifier == identifier


class Sold(BaseModel):
    price: int


class Sales(BaseModel):
    id: str
    total: int = 0

    @applies
    def add(self, event: Sold) -> None:
        self.total += event.price


class Item(BaseModel):
    id: int
    name: str


@pytest.fixture
def tenancy(marten_databases: MartenDatabases) -> Buckets:
    return Buckets([marten_databases.new(None) for _ in range(3)])


@pytest.fixture
async def store(tenancy: Buckets) -> AsyncIterator[MultiDatabaseStore]:
    options = StoreOptions(
        auto_create=AutoCreate.CREATE_OR_UPDATE, stream_identity=StreamIdentity.STRING, tenancy=TenancyStyle.CONJOINED
    )
    async with MultiDatabaseStore(tenancy, options) as store:
        store.documents.register(Item, partition_by=HashPartitions(Metadata.TENANT_ID, PARTITIONS))
        store.projections.snapshot(Sales, SnapshotLifecycle.ASYNC)
        yield store


@pytest.mark.baseline(
    f"{SHARDING}.applies_schema_changes_to_each_shard_database",
    f"{SHARDING}.routes_each_tenant_to_the_expected_database",
    f"{SHARDING}.can_bulk_insert_and_query_per_tenant",
    f"{SHARDING}.clean_deletes_documents_across_all_shard_databases",
    f"{SHARDING}.tenant_ids_are_spread_over_multiple_databases",
    f"{SHARDING}.writes_go_to_multiple_shards",
)
async def test_tenants_are_spread(store: MultiDatabaseStore, tenancy: Buckets) -> None:
    await store.apply_all_configured_changes_to_databases()
    for database in await tenancy.databases():
        with psycopg.connect(database.conninfo) as connection:
            query = "select tablename from pg_tables where tablename like 'mt_doc_item%' order by 1"
            found = [name for (name,) in connection.execute(query)]
            assert found == ["mt_doc_item", *(f"mt_doc_item_{name}" for name in PARTITIONS)]
    for number, tenant in enumerate(TENANTS):
        own = await store.for_tenant(tenant)
        assert await own.bulk_insert([Item(id=i + 1, name=tenant) for i in range(number)], tenant=tenant) == number
        async with store.lightweight_session(tenant=tenant) as session:
            session.store(Item(id=100, name=tenant))
            session.events.append("till", Sold(price=number), Sold(price=1))
            await session.save_changes()

    used = {tenancy.database_of(tenant).identifier for tenant in TENANTS}
    assert len(used) == 3
    for database in await tenancy.databases():
        with psycopg.connect(database.conninfo) as connection:
            stored = connection.execute("select tenant_id, count(*) from mt_doc_item group by 1").fetchall()
            assert dict(stored) == {
                tenant: number + 1 for number, tenant in enumerate(TENANTS) if tenancy.database_of(tenant) == database
            }

    async with store.projection_daemon() as daemon:
        await daemon.catch_up(timedelta(seconds=30))
    for number, tenant in enumerate(TENANTS):
        async with store.query_session(tenant=tenant) as session:
            assert await session.load(Sales, "till") == Sales(id="till", total=number + 1)
            assert await session.query(Item).where(fields(Item).name != tenant).count() == 0

    for each in await store.databases():
        await each.clean.delete_all_documents()
    for tenant in TENANTS:
        async with store.query_session(tenant=tenant) as session:
            assert not await session.query(Item).exists()
