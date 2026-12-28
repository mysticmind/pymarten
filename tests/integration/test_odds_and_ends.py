"""Scenarios of .NET's tests that belong to no larger group."""

import asyncio
from uuid import UUID, uuid4

import pytest
import sqlalchemy as sa
from psycopg import AsyncConnection
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    DocumentStore,
    Index,
    ManagedTenantPartitions,
    SessionOptions,
    SnapshotLifecycle,
    StoreOptions,
    TenancyStyle,
    applies,
)
from tests.database import MartenDatabases

SPACES = "DocumentDbTests.schema_migration_regressions"
TENANTS = "TenantPartitionedEventsTests"


class Item(BaseModel):
    id: UUID
    name: str = ""


class Leg(BaseModel):
    miles: int = 0


class Trip(BaseModel):
    id: UUID
    miles: int = 0

    @applies
    def leg(self, event: Leg) -> None:
        self.miles += event.miles


@pytest.mark.baseline(
    "StressTests.ability_to_use_an_existing_connection_and_transaction.pass_in_current_connection_and_transaction_async"
)
async def test_replacing_documents_in_a_transaction_of_the_caller(marten_databases: MartenDatabases) -> None:
    conninfo = marten_databases.new(None)
    async with DocumentStore(conninfo, StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)) as store:
        await store.bulk_insert([Item(id=uuid4()) for _ in range(100)])
        async with await AsyncConnection.connect(conninfo) as connection:
            await connection.execute("delete from mt_doc_item")
            async with store.query_session() as other:
                assert await other.query(Item).count() == 100
            async with store.lightweight_session(options=SessionOptions(connection=connection)) as session:
                session.store(*(Item(id=uuid4()) for _ in range(5)))
                await session.save_changes()
            async with store.query_session() as other:
                assert await other.query(Item).count() == 100
            await connection.commit()
        async with store.query_session() as other:
            assert await other.query(Item).count() == 5


@pytest.mark.baseline(
    f"{SPACES}.space_after_table_name_does_not_cause_exception_on_update",
    f"{SPACES}.space_before_table_name_does_not_cause_exception_on_update",
    f"{SPACES}.space_in_table_name_does_not_cause_exception_on_update",
)
@pytest.mark.parametrize("column", ["space after ", " space before", "space inname"])
async def test_names_with_spaces_in_your_own_tables(marten_databases: MartenDatabases, column: str) -> None:
    table = sa.Table("test_space", sa.MetaData(), sa.Column(column, sa.Integer))
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, schema_objects=(table,))
    conninfo = marten_databases.new(None)
    for _ in range(2):
        async with DocumentStore(conninfo, options) as store:
            await store.storage.apply_all_configured_changes_to_database()
            await store.storage.assert_database_matches_configuration()
            assert not (await store.storage.create_migration()).updates


@pytest.mark.baseline(
    "CoreTests.closed_shape_duplicated_fields_tests.only_for_searching_columns_are_not_written_by_save"
)
async def test_an_index_needs_no_column(marten_databases: MartenDatabases) -> None:
    async with DocumentStore(
        marten_databases.new(None), StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)
    ) as store:
        store.documents.register(Item, indexes=[Index("name")])
        item = Item(id=uuid4(), name="indexed")
        async with store.lightweight_session() as session:
            session.store(item)
            await session.save_changes()
            columns = await session.query_rows(
                str, t"select column_name::text from information_schema.columns where table_name = 'mt_doc_item'"
            )
            assert "id" in columns
            assert "name" not in columns
        async with store.query_session() as query:
            assert await query.load(Item, item.id) == item


@pytest.mark.baseline(
    f"{TENANTS}.per_tenant_rebuild_cancellation.pre_cancelled_token_does_not_disturb_the_cell",
    f"{TENANTS}.append_return_shapes_under_partitioning.append_via_IEnumerable_lands_in_tenants_partition",
)
async def test_a_cancelled_rebuild_of_one_tenant(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        tenancy=TenancyStyle.CONJOINED,
        partition_events_by_tenant=True,
        partition_tenants=ManagedTenantPartitions(schema="parts"),
    )
    async with DocumentStore(marten_databases.new(None), options) as store:
        store.projections.snapshot(Trip, SnapshotLifecycle.ASYNC)
        await store.storage.add_tenants(["alpha", "beta"])
        stream = uuid4()
        for tenant, miles in (("alpha", 10), ("beta", 7)):
            async with store.lightweight_session(tenant=tenant) as session:
                session.events.start_stream(stream, *[Leg(miles=miles), Leg(miles=miles)])
                await session.save_changes()
                session.events.append(stream, *[Leg(miles=1)])
                await session.save_changes()
                assert len(await session.events.fetch_stream(stream)) == 3
        daemon = store.projection_daemon()
        cancelled = asyncio.ensure_future(daemon.rebuild(Trip, tenant="alpha"))
        cancelled.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cancelled

        async def miles_of(tenant: str) -> list[int]:
            async with store.query_session(tenant=tenant) as session:
                return [trip.miles for trip in await session.query(Trip).to_list()]

        assert (await miles_of("alpha"), await miles_of("beta")) == ([], [])
        await daemon.rebuild(Trip, tenant="alpha")
        assert (await miles_of("alpha"), await miles_of("beta")) == ([21], [])
        await daemon.rebuild(Trip, tenant="beta")
        assert (await miles_of("alpha"), await miles_of("beta")) == ([21], [15])
