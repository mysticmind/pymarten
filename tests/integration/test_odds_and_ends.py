"""Scenarios of .NET's tests that belong to no larger group."""

import asyncio
import json
import logging
from collections import defaultdict
from typing import Annotated
from uuid import UUID, uuid4

import pytest
import sqlalchemy as sa
from psycopg import AsyncConnection
from pydantic import BaseModel, ConfigDict, RootModel

from pymarten import (
    AutoCreate,
    ChangeListener,
    ChangeSet,
    ConfigurationError,
    DocumentSession,
    DocumentStore,
    Event,
    EventProjection,
    Index,
    ManagedTenantPartitions,
    NaturalKey,
    ProjectionLifecycle,
    SessionOptions,
    SingleStreamProjection,
    SnapshotLifecycle,
    StoreOptions,
    TenancyStyle,
    applies,
    natural_key_source,
    projects,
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


class Code(RootModel[str]):
    model_config = ConfigDict(frozen=True)


class Opened(BaseModel):
    code: Code


class Parcel(BaseModel):
    id: UUID
    code: Annotated[Code | None, NaturalKey()] = None
    miles: int = 0

    @natural_key_source
    @applies
    def opened(self, event: Opened) -> None:
        self.code = event.code

    @applies
    def leg(self, event: Leg) -> None:
        self.miles += event.miles


@pytest.mark.baseline(
    "EventSourcingTests.natural_key_store_shapes.an_async_aggregate_without_revisions_is_fetched_by_key"
)
async def test_the_key_of_an_async_aggregate_is_known_before_the_daemon_runs(marten_databases: MartenDatabases) -> None:
    async with DocumentStore(
        marten_databases.new(None), StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)
    ) as store:
        store.projections.snapshot(Parcel, SnapshotLifecycle.ASYNC)
        stream = uuid4()
        async with store.lightweight_session() as session:
            session.events.start_stream(stream, Opened(code=Code("A-1")), Leg(miles=3))
            await session.save_changes()
        async with store.lightweight_session() as session:
            found = await session.events.fetch_for_writing(Parcel, Code("A-1"))
            assert (found.id, found.current_version) == (stream, 2)
            assert found.aggregate == Parcel(id=stream, code=Code("A-1"), miles=3)


class Items(EventProjection):
    batch_size = 5

    @projects
    def leg(self, event: Event[Leg]) -> Item:
        return Item(id=uuid4(), name=str(event.sequence))


class Note(BaseModel):
    id: UUID


class Notes(EventProjection):
    @projects
    def leg(self, event: Event[Leg]) -> Note:
        return Note(id=event.id)


class Trips(SingleStreamProjection[Trip]):
    batch_size = 3

    @applies
    def traveled(self, event: Leg, trip: Trip) -> None:
        trip.leg(event)


class Sizes(ChangeListener):
    """How far each commit came, or how much there was in it."""

    def __init__(self) -> None:
        self.seen = defaultdict[str, list[int]](list)

    async def after_commit(self, session: DocumentSession, changes: ChangeSet) -> None:  # noqa: ARG002
        documents = [*changes.inserted, *changes.updated]
        for each in documents:
            if isinstance(each, Trip | Parcel):
                self.seen[type(each).__name__].append(each.miles)
        for model in (Item, Note):
            if count := sum(isinstance(each, model) for each in documents):
                self.seen[model.__name__].append(count)


@pytest.mark.baseline("EventSourcingTests.when_registering_a_custom_projection_type.can_customize_the_async_options")
async def test_projections_have_batches_of_their_own_size(marten_databases: MartenDatabases) -> None:
    sizes = Sizes()
    options = StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE, async_listeners=(sizes,))
    async with DocumentStore(marten_databases.new(None), options) as store:
        store.projections.add(Items(), ProjectionLifecycle.ASYNC)
        store.projections.add(Trips(), ProjectionLifecycle.ASYNC)
        store.projections.snapshot(Parcel, SnapshotLifecycle.ASYNC, batch_size=4)
        store.projections.composite("Both", batch_size=7).add(Notes())
        async with store.lightweight_session() as session:
            session.events.start_stream(uuid4(), *(Leg(miles=1) for _ in range(12)))
            await session.save_changes()
        await store.projection_daemon().catch_up()
    assert sizes.seen == {"Item": [5, 5, 2], "Trip": [3, 6, 9, 12], "Parcel": [4, 8, 12], "Note": [7, 5]}


def test_a_batch_has_at_least_one_event() -> None:
    store = DocumentStore("", StoreOptions())
    with pytest.raises(ConfigurationError, match="batch_size of Trip must be at least 1"):
        store.projections.snapshot(Trip, SnapshotLifecycle.ASYNC, batch_size=0)


class Pair(BaseModel):
    id: UUID
    pair: tuple[str, int]


@pytest.mark.baseline("LinqTests.join_operators.a_document_holding_a_tuple_serializes_as_the_serializer_writes_it")
async def test_a_tuple_in_a_document(marten_databases: MartenDatabases) -> None:
    async with DocumentStore(
        marten_databases.new(None), StoreOptions(auto_create=AutoCreate.CREATE_OR_UPDATE)
    ) as store:
        document = Pair(id=uuid4(), pair=("Alice", 3))
        async with store.lightweight_session() as session:
            session.store(document)
            await session.save_changes()
        async with store.query_session() as query:
            stored = await query.load_json(Pair, document.id)
            assert stored is not None
            assert json.loads(stored) == {"Id": str(document.id), "Pair": ["Alice", 3]}
            assert await query.load(Pair, document.id) == document


@pytest.mark.baseline(
    "DocumentDbTests.DocumentMappingTests.override_the_alias_converts_tablename_with_schema_to_lowercase",
    "DocumentDbTests.DocumentMappingTests.override_the_alias_converts_tablename_with_different_schema_to_lowercase",
)
def test_an_alias_becomes_lower_case() -> None:
    store = DocumentStore("", StoreOptions())
    store.documents.register(Item, alias="Users")
    store.documents.register(Pair, alias="Pairs", schema="other")
    assert store.documents.mapping_for(Item).location == ("public", "mt_doc_users")
    assert store.documents.mapping_for(Pair).location == ("other", "mt_doc_pairs")


LOGGED = f"{TENANTS}.first_use_ddl_goes_to_the_migration_logger"


@pytest.mark.baseline(
    f"{LOGGED}.the_events_features_ddl_goes_to_the_stores_logger_by_default",
    f"{LOGGED}.the_events_features_ddl_goes_to_the_databases_migration_logger",
)
async def test_changes_of_the_schema_are_logged(
    marten_databases: MartenDatabases, caplog: pytest.LogCaptureFixture
) -> None:
    options = StoreOptions(
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        tenancy=TenancyStyle.CONJOINED,
        partition_events_by_tenant=True,
        partition_tenants=ManagedTenantPartitions(schema="parts"),
    )
    conninfo = marten_databases.new(None)
    async with DocumentStore(conninfo, options) as store:
        with caplog.at_level(logging.DEBUG, "pymarten.schema"):
            await store.storage.add_tenants(["alpha"])
        logged = "\n".join(caplog.messages)
        assert "mt_events" in logged
        assert "mt_streams" in logged
        caplog.clear()
        store.documents.register(Item, indexes=[Index("name", name="by_name")])
        with caplog.at_level(logging.INFO, "pymarten.schema"):
            await store.storage.apply_all_configured_changes_to_database()
        assert [record.levelname for record in caplog.records] == ["INFO"]
        assert caplog.messages[0].startswith("Changing the schema, in ")
        caplog.clear()
        with caplog.at_level(logging.DEBUG, "pymarten.schema"):
            await store.storage.apply_all_configured_changes_to_database()
        assert not caplog.messages
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(Item, indexes=[Index("name", name="another", concurrent=True)])
        with caplog.at_level(logging.INFO, "pymarten.schema"):
            await store.storage.apply_all_configured_changes_to_database()
        assert any(message.startswith("Building the index") and "another" in message for message in caplog.messages)
