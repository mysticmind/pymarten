"""Tables, functions and sequences of the application, next to those of the store."""

from uuid import uuid4

import psycopg
import pytest
import sqlalchemy as sa
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    ManagedTenantPartitions,
    StoreOptions,
    TenancyStyle,
    TenantTable,
)
from tests.database import MartenDatabases

OBJECTS = "CoreTests.adding_custom_schema_objects"


class Bill(BaseModel):
    id: int


def rates(*more: sa.Column[object]) -> sa.Table:
    return sa.Table("rates", sa.MetaData(), sa.Column("currency", sa.String, primary_key=True), *more)


FUNCTION = """
create function {schema}.bills_above(lowest integer) returns bigint language sql
as $$ select count(*) from {schema}.mt_doc_bill where id > lowest $$
"""


@pytest.mark.baseline(
    f"{OBJECTS}.build_a_table",
    f"{OBJECTS}.create_a_function",
    f"{OBJECTS}.create_a_sequence",
    f"{OBJECTS}.enable_an_extension",
    f"{OBJECTS}.extension_feature_is_active_with_custom_extended_objects",
    "DocumentDbTests.ability_to_add_custom_storage_features.can_register_a_custom_feature",
)
async def test_own_objects(marten_databases: MartenDatabases) -> None:
    conninfo, schema = marten_databases.empty(), f"own_{uuid4().hex}"
    objects = (rates(), "create sequence {schema}.numbers start 7", FUNCTION)
    options = StoreOptions(schema=schema, schema_objects=objects)
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(Bill)
        await store.storage.apply_all_configured_changes_to_database()
        assert not await store.storage.create_migration()
        async with store.lightweight_session() as session:
            session.store(Bill(id=1), Bill(id=2))
            session.queue_sql(t"insert into {schema:i}.rates values ('EUR')")
            await session.save_changes()
            assert await session.next_sequence_value(f"{schema}.numbers") == 7
            assert await session.next_sequence_value(f"{schema}.numbers") == 8
        with psycopg.connect(conninfo) as connection:
            assert connection.execute(t"select {schema:i}.bills_above(1)").fetchone() == (1,)
    # They change like everything else, and keep what is in there.
    changed = (rates(sa.Column("rate", sa.Numeric)), objects[1], FUNCTION.replace("id > lowest", "id >= lowest"))
    async with DocumentStore(conninfo, StoreOptions(schema=schema, schema_objects=changed)) as store:
        store.documents.register(Bill)
        assert await store.storage.create_migration()
        await store.storage.apply_all_configured_changes_to_database()
        assert not await store.storage.create_migration()
        with psycopg.connect(conninfo) as connection:
            assert connection.execute(t"select {schema:i}.bills_above(1)").fetchone() == (2,)
            assert connection.execute(t"select * from {schema:i}.rates").fetchall() == [("EUR", None)]
        assert "bills_above" in await store.storage.to_database_script()
    # Without them, they stay.
    async with DocumentStore(conninfo, StoreOptions(schema=schema, auto_create=AutoCreate.ALL)) as store:
        store.documents.register(Bill)
        assert not await store.storage.create_migration()


@pytest.mark.parametrize(
    "unsupported", ["create view {schema}.all_bills as select 1 as one", "create type {schema}.size as enum ('s')"]
)
async def test_other_objects(marten_databases: MartenDatabases, unsupported: str) -> None:
    async with DocumentStore(marten_databases.empty(), StoreOptions(schema_objects=(unsupported,))) as store:
        with pytest.raises(ConfigurationError, match="only tables, functions and sequences"):
            await store.storage.create_migration()


OWN = "CoreTests.partition_extended_table_per_tenant"


class Entry(BaseModel):
    id: int


def ledger(schema: str | None = None) -> sa.Table:
    return sa.Table(
        "ledger",
        sa.MetaData(),
        sa.Column("tenant_id", sa.String, primary_key=True),
        sa.Column("id", sa.BigInteger, primary_key=True),
        sa.Column("amount", sa.Integer),
        schema=schema,
    )


@pytest.mark.baseline(
    f"{OWN}.the_table_is_partitioned_like_the_document_tables",
    f"{OWN}.reapplying_the_schema_over_existing_tenants_does_not_rebuild_the_table",
)
async def test_a_partition_for_each_tenant(marten_databases: MartenDatabases) -> None:
    conninfo, schema = marten_databases.empty(), f"own_{uuid4().hex}"
    options = StoreOptions(
        schema=schema,
        tenancy=TenancyStyle.CONJOINED,
        partition_tenants=ManagedTenantPartitions(),
        schema_objects=(TenantTable(ledger()),),
    )

    def partitions(table: str) -> list[tuple[str, int]]:
        query = t"""
            select c.relname from pg_inherits join pg_class c on c.oid = inhrelid
            where inhparent = to_regclass({f"{schema}.{table}"}) order by 1
        """
        with psycopg.connect(conninfo) as connection:
            found = []
            for (name,) in connection.execute(query).fetchall():
                [[count]] = connection.execute(t"select count(*) from {schema:i}.{name:i}").fetchall()
                found.append((name.removeprefix(f"{table}_"), count))
            return found

    for _ in range(2):
        async with DocumentStore(conninfo, options) as store:
            store.documents.register(Entry)
            await store.storage.apply_all_configured_changes_to_database()
            await store.storage.add_tenants(["acme", "globex"])
            assert not await store.storage.create_migration()
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(Entry)
        await store.storage.add_tenants(["initech"])
        for tenant in ("acme", "globex", "globex"):
            async with store.lightweight_session(tenant=tenant) as session:
                number = uuid4().int % 10**9
                session.queue_sql(t"insert into {schema:i}.ledger values ({tenant}, {number}, 5)")
                await session.save_changes()
        assert partitions("ledger") == [("acme", 1), ("globex", 2), ("initech", 0)]
        assert [name for name, _ in partitions("mt_doc_entry")] == ["acme", "globex", "initech"]
        await store.storage.remove_tenants(["acme"])
        await store.clean.delete_all_tenant_data("globex")
        assert partitions("ledger") == [("initech", 0)]
        assert not await store.storage.create_migration()


@pytest.mark.baseline(
    f"{OWN}.a_store_without_marten_managed_tenant_partitioning_refuses",
    f"{OWN}.a_table_without_a_tenant_id_column_is_refused",
)
def test_tables_without_tenants() -> None:
    with pytest.raises(ConfigurationError, match="needs a column tenant_id in its primary key"):
        TenantTable(rates())
    with pytest.raises(ConfigurationError, match="ledger needs `partition_tenants=ManagedTenantPartitions"):
        StoreOptions(schema_objects=(TenantTable(ledger()),))
    with pytest.raises(ConfigurationError, match="must be in the schema of the store"):
        StoreOptions(schema_objects=(TenantTable(ledger(schema="other")),), partition_tenants=ManagedTenantPartitions())
