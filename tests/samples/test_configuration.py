"""Samples for the pages about configuration, tenants, the schema and operations."""

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from enum import Enum
from pathlib import Path
from typing import override
from uuid import UUID, uuid7

import psycopg
import pytest
import sqlalchemy as sa
from pydantic import BaseModel, Field

from pymarten import (
    DEFAULT_TENANT,
    AutoCreate,
    Casing,
    ChangeSet,
    ConfigurationError,
    ConjoinedToPartitionedMigration,
    ContinuousAggregate,
    DatabasePool,
    DatabaseTable,
    DocumentSession,
    DocumentStore,
    EnumStorage,
    ExplicitAssignment,
    FlatTableProjection,
    FullTextIndex,
    HashPartitions,
    Hypertable,
    Index,
    JsonOptions,
    ListPartitions,
    ManagedTenantPartitions,
    Metadata,
    MultiDatabaseStore,
    NewDatabase,
    Period,
    PooledDatabase,
    ProjectionLifecycle,
    RangePartitions,
    RollingPartitions,
    SessionListener,
    SingleServer,
    SmallestDatabase,
    SnapshotLifecycle,
    SpatialIndex,
    StaticDatabases,
    StoreOptions,
    TargetServer,
    TelemetryOptions,
    TenancyStyle,
    TenantIdStyle,
    TenantTable,
    TrackLevel,
    UnknownTenantError,
    VectorDistance,
    VectorIndex,
    fields,
    json_names,
    spatial,
    text_search,
)
from pymarten.cli import run
from pymarten.geometry import Point, Polygon
from pymarten.health import HealthStatus, HighWaterCheck, ParkedIdentitiesCheck, ProjectionLagCheck
from pymarten.npgsql import command_timeout_of, from_npgsql, to_npgsql
from tests.database import MartenDatabases


class Customer(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    name: str


class Invoice(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    total: int


class InvoiceSent(BaseModel):
    total: int


class Sent(BaseModel):
    id: UUID
    total: int

    @classmethod
    def evolve(cls, _: Sent | None, event: InvoiceSent) -> Sent:
        return cls(id=uuid7(), total=event.total)


# region sample_store_module
def create_store() -> DocumentStore:
    options = StoreOptions(
        schema="shop",
        event_schema="shop_events",
        auto_create=AutoCreate.NONE if os.environ.get("PRODUCTION") else AutoCreate.CREATE_OR_UPDATE,
    )
    store = DocumentStore(os.environ["DATABASE_URL"], options)
    store.documents.register(Customer, indexes=[Index("name")])
    store.events.register(InvoiceSent)
    return store


# endregion


# region sample_web_application
@asynccontextmanager
async def lifespan(app: dict[str, DocumentStore]) -> AsyncIterator[None]:  # for FastAPI, Starlette or Litestar
    async with create_store() as store, store.projection_daemon():
        app["store"] = store
        yield


async def session_of(app: dict[str, DocumentStore]) -> AsyncIterator[DocumentSession]:  # a dependency of requests
    async with app["store"].lightweight_session() as session:
        yield session


# endregion


async def test_web_application(dsn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATABASE_URL", dsn)
    app: dict[str, DocumentStore] = {}
    async with lifespan(app):
        async for session in session_of(app):
            session.store(Customer(name="Alice"))
            await session.save_changes()


class NoRoomError(Exception):
    pass


async def test_store_options(dsn: str) -> None:
    # region sample_connection_options
    def translate(error: psycopg.Error) -> Exception | None:
        return NoRoomError() if isinstance(error, psycopg.errors.DiskFull) else None

    options = StoreOptions(
        command_timeout=timedelta(seconds=5),
        pool_size=20,
        check_connections_after=timedelta(seconds=30),
        read_from=TargetServer.PREFER_STANDBY,  # for sessions that only read
        translate_error=translate,
    )
    # endregion
    options = replace(options, auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(dsn, options) as store, store.query_session() as session:
        assert await session.query(Customer).count() == 0


# region sample_json_names
@json_names(PICK_UP="pick-up")
class Delivery(Enum):
    HOME = 0
    PICK_UP = 1


# endregion


class Parcel(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    customer_name: str
    delivery: Delivery


async def test_json(dsn: str, options: StoreOptions) -> None:
    # region sample_json_options
    json = JsonOptions(casing=Casing.CAMEL, enums=EnumStorage.STRING)
    store = DocumentStore(dsn, replace(options, json=json))
    # endregion
    async with store, store.lightweight_session() as session:
        parcel = Parcel(customer_name="Alice", delivery=Delivery.PICK_UP)
        session.store(parcel)
        await session.save_changes()
        text = await session.load_json(Parcel, parcel.id)
        assert text is not None
        assert '"customerName"' in text
        assert '"pick-up"' in text


async def test_schema(dsn: str, options: StoreOptions, tmp_path: Path) -> None:
    store = DocumentStore(dsn, options)
    store.documents.register(Customer)
    script = tmp_path / "2.customers.sql"
    # region sample_migrations
    migration = await store.storage.create_migration()
    if migration:
        print(migration.update_sql, migration.creates_only, migration.obstacles)

    await store.storage.write_migration_file(script)  # to review, and one that undoes it next to it
    await store.storage.apply_all_configured_changes_to_database()  # all or nothing
    await store.storage.assert_database_matches_configuration()  # fails and lists the differences
    # endregion
    assert script.exists()
    # region sample_database_script
    script.write_text(await store.storage.to_database_script())
    # endregion


async def test_schema_objects(dsn: str, options: StoreOptions) -> None:
    # region sample_schema_objects
    stock = sa.Table("stock", sa.MetaData(), sa.Column("item", sa.String, primary_key=True), sa.Column("n", sa.Integer))
    options = replace(
        options,
        schema_objects=(stock, "create sequence {schema}.invoice_numbers"),
        schema_role=None,  # or the role that owns everything
        ignored_event_indexes=frozenset({"events_by_hand"}),
    )
    # endregion
    store = DocumentStore(dsn, options)
    assert await store.storage.apply_all_configured_changes_to_database()


async def test_cleaning(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    store.events.register(InvoiceSent)
    async with store:
        async with store.lightweight_session() as session:
            session.store(Customer(name="Alice"), Invoice(total=1))
            stream_id = session.events.start_stream(None, InvoiceSent(total=1))
            await session.save_changes()
        # region sample_cleaning
        await store.clean.delete_documents(Customer)
        await store.clean.delete_documents_except(Customer)
        await store.clean.delete_all_documents()
        await store.clean.delete_single_event_stream(stream_id)
        await store.clean.delete_all_event_data()
        await store.clean.completely_remove(Customer)  # drops the table
        await store.clean.completely_remove_all()  # drops everything of the store
        # endregion


async def test_conjoined(dsn: str, options: StoreOptions) -> None:
    # region sample_conjoined
    options = replace(
        options,
        tenancy=TenancyStyle.CONJOINED,
        tenant_id_style=TenantIdStyle.FORCE_LOWER_CASE,
        allow_default_tenant=False,
    )
    store = DocumentStore(dsn, options)
    store.documents.register(Customer, tenancy=TenancyStyle.SINGLE)  # shared by all
    store.documents.register(Invoice, indexes=[Index("total", unique=True, per_tenant=True)])
    # endregion
    async with store:
        # region sample_tenant_sessions
        async with store.lightweight_session(tenant="acme") as session:
            session.store(Invoice(total=20))
            session.for_tenant("globex").store(Invoice(total=20))
            await session.save_changes()  # both in one transaction
        # endregion
        async with store.query_session(tenant="acme") as session:
            # region sample_query_tenants
            i = fields(Invoice)
            mine = await session.query(Invoice).to_list()
            both = await session.query(Invoice).for_tenants("acme", "globex").to_list()
            everybodys = await session.query(Invoice).where(i.total > 10).for_all_tenants().count()
            # endregion
            assert (len(mine), len(both), everybodys) == (1, 2, 2)
        with pytest.raises(ConfigurationError):
            async with store.query_session() as session:
                await session.query(Invoice).to_list()
        # region sample_delete_tenant
        await store.clean.delete_all_tenant_data("acme")
        # endregion


# region sample_global_aggregate
class PriceSet(BaseModel):
    product: str
    price: int


class Catalogue(BaseModel):
    id: UUID
    prices: dict[str, int] = {}

    def evolve(self, event: PriceSet) -> None:
        self.prices[event.product] = event.price


# endregion


async def test_global_aggregate(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, replace(options, tenancy=TenancyStyle.CONJOINED))
    # region sample_register_global_aggregate
    store.projections.snapshot(Catalogue, SnapshotLifecycle.INLINE, is_global=True)
    # endregion
    async with store:
        async with store.lightweight_session(tenant="acme") as session:
            catalogue_id = session.events.start_stream(None, PriceSet(product="tea", price=5))
            await session.save_changes()
        async with store.query_session(tenant="globex") as session:
            assert await session.load(Catalogue, catalogue_id) is not None
            # region sample_read_global_stream
            events = await session.for_tenant(DEFAULT_TENANT).events.fetch_stream(catalogue_id)
            # endregion
            assert len(events) == 1


async def test_tenant_partitions(dsn: str, options: StoreOptions) -> None:
    # region sample_tenant_partitions
    ledger = sa.Table(
        "ledger",
        sa.MetaData(),
        sa.Column("tenant_id", sa.String, primary_key=True),
        sa.Column("entry", sa.BigInteger, primary_key=True),
    )
    options = replace(
        options,
        tenancy=TenancyStyle.CONJOINED,
        partition_tenants=ManagedTenantPartitions(),
        partition_events_by_tenant=True,
        schema_objects=(TenantTable(ledger),),
    )
    store = DocumentStore(dsn, options)
    store.documents.register(Invoice)
    store.events.register(InvoiceSent)

    await store.storage.add_tenants(["acme", "globex"])
    # endregion
    async with store:
        async with store.lightweight_session(tenant="acme") as session:
            session.store(Invoice(total=1))
            session.events.start_stream(None, InvoiceSent(total=1))
            await session.save_changes()
        async with store.lightweight_session(tenant="initech") as session:
            session.store(Invoice(total=1))
            with pytest.raises(UnknownTenantError):
                await session.save_changes()
        assert sorted(await store.fetch_tenants()) == ["acme", "globex"]
        # region sample_remove_tenants
        await store.storage.remove_tenants(["globex"])  # with all of their data
        # endregion


async def test_migrate_to_partitions(dsn: str, options: StoreOptions) -> None:
    old = DocumentStore(dsn, replace(options, tenancy=TenancyStyle.CONJOINED))
    new = DocumentStore(
        dsn,
        replace(options, schema="partitioned", tenancy=TenancyStyle.CONJOINED, partition_events_by_tenant=True),
    )
    old.events.register(InvoiceSent)
    new.events.register(InvoiceSent)
    async with old, new:
        async with old.lightweight_session(tenant="acme") as session:
            session.events.start_stream(None, InvoiceSent(total=1))
            await session.save_changes()
        # region sample_migrate_to_partitions
        migration = ConjoinedToPartitionedMigration(old, new)
        for tenant in await migration.build_plan():
            print(tenant.tenant_id, tenant.event_count, tenant.is_completed)
        result = await migration.execute()
        # endregion
        assert (result.migrated, result.event_count) == (["acme"], 1)


async def test_row_level_security(dsn: str, options: StoreOptions) -> None:
    # region sample_row_level_security
    options = replace(options, tenancy=TenancyStyle.CONJOINED, row_level_security=True)
    # endregion
    async with DocumentStore(dsn, options) as store, store.lightweight_session(tenant="acme") as session:
        session.store(Invoice(total=1))
        await session.save_changes()


async def test_static_databases(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    acme_dsn, others_dsn = marten_databases.new(None), marten_databases.new(None)
    # region sample_static_databases
    tenancy = StaticDatabases({"acme": (acme_dsn, ["acme"]), "others": (others_dsn, ["globex", "initech"])})
    store = MultiDatabaseStore(tenancy, replace(options, tenancy=TenancyStyle.CONJOINED))
    store.documents.register(Invoice)
    store.projections.snapshot(Catalogue, SnapshotLifecycle.ASYNC)

    await store.apply_all_configured_changes_to_databases()
    async with store:
        async with store.lightweight_session(tenant="acme") as session:
            session.store(Invoice(total=20))
            await session.save_changes()

        async with store.projection_daemon():  # for all databases
            ...
        # endregion
        # region sample_query_across_databases
        invoices = await store.query_across_databases(lambda session: session.query(Invoice).to_list())
        # endregion
        assert len(invoices) == 1
        # region sample_store_of_tenant
        acme = await store.for_tenant("acme")
        await acme.fetch_event_store_statistics()
        for database in await store.databases():
            print(database.uri)
        # endregion
        assert await store.find_for_tenant("nobody") is None


async def test_database_table(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    main_dsn, acme_dsn = marten_databases.new(None), marten_databases.new(None)
    # region sample_database_table
    tenants = DatabaseTable(main_dsn, schema="tenants")
    await tenants.add("acme", acme_dsn)

    async with MultiDatabaseStore(tenants, options) as store, store.lightweight_session(tenant="acme") as session:
        session.store(Invoice(total=20))
        await session.save_changes()

    await tenants.disable("acme")  # DisabledTenantError for new sessions, until enable("acme")
    # endregion
    assert await tenants.disabled() == ["acme"]
    await tenants.enable("acme")
    await tenants.remove("acme")


async def test_single_server(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    admin_dsn = marten_databases.new(None)
    name = f"initech_{uuid7().hex}"
    # region sample_single_server
    tenancy = SingleServer(admin_dsn, tenants=[name], new_databases=NewDatabase(connection_limit=50))
    # endregion
    try:
        async with MultiDatabaseStore(tenancy, options) as store, store.lightweight_session(tenant=name) as session:
            session.store(Invoice(total=20))
            await session.save_changes()
    finally:
        with psycopg.connect(admin_dsn, autocommit=True) as connection:
            connection.execute(psycopg.sql.SQL("drop database {} with (force)").format(psycopg.sql.Identifier(name)))


# region sample_tenant_assignment
class FewestConnections(SmallestDatabase):
    @override
    async def size_of(self, database: PooledDatabase) -> float:
        async with await psycopg.AsyncConnection.connect(database.conninfo) as connection:
            found = await (await connection.execute("select count(*) from pg_stat_activity")).fetchone()
            return float(found[0]) if found else 0


# endregion


async def test_database_pool(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    main_dsn, first_dsn, second_dsn = (marten_databases.new(None) for _ in range(3))
    # region sample_database_pool
    pool = DatabasePool(
        main_dsn,
        {"shard_01": first_dsn, "shard_02": second_dsn},
        schema="tenants",
        assignment=FewestConnections(),  # or HashAssignment(), the default, or ExplicitAssignment()
    )
    options = replace(
        options,
        tenancy=TenancyStyle.CONJOINED,
        partition_tenants=ManagedTenantPartitions(schema="tenants"),
        partition_events_by_tenant=True,
    )
    async with MultiDatabaseStore(pool, options) as store:
        shard = await store.add_tenant("acme")  # or the first session does it
        await pool.mark_full(shard)
        for database in await pool.pooled_databases():
            print(database.identifier, database.tenant_count, database.is_full)
        await store.remove_tenant("acme")  # with all of its data
    # endregion
    assert ExplicitAssignment is not None


class Issue(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    status: str
    age: int = 0


class Reading(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    sensor: str
    taken_at: datetime
    value: float


async def test_partitions(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    # region sample_partitions
    store.documents.register(
        Issue, partition_by=ListPartitions("status", {"open": "Open", "done": ["Fixed", "Rejected"]})
    )
    store.documents.register(Invoice, partition_by=RangePartitions("total", {"small": (0, 100), "big": (100, 10_000)}))
    store.documents.register(Parcel, partition_by=HashPartitions("id", ["one", "two", "three"]))
    store.documents.register(Customer, soft_deleted=True, partition_by=Metadata.DELETED)
    # endregion
    # region sample_rolling_partitions
    store.documents.register(Reading, partition_by=RollingPartitions("taken_at", Period.MONTH, ahead=2, behind=12))

    await store.storage.apply_all_configured_changes_to_database()
    await store.storage.apply_rolling_partitions()  # once a day: adds new ones, and drops old ones with their documents
    # endregion
    # region sample_rolling_partitions_apart
    await store.storage.roll_partitions_forward()
    dropped = await store.storage.drop_aged_partitions()
    # endregion
    assert dropped == []


# region sample_hypertable_projection
class ReadingTaken(BaseModel):
    sensor: str
    taken_at: datetime
    value: float


class Readings(FlatTableProjection):
    table = sa.Table(
        "readings",
        sa.MetaData(),
        sa.Column("taken_at", sa.DateTime(timezone=True), primary_key=True),
        sa.Column("sensor", sa.String),
        sa.Column("value", sa.Double),
    )
    hypertable = Hypertable("taken_at")

    def __init__(self) -> None:
        super().__init__()
        self.project(ReadingTaken, key="taken_at").map("sensor").map("value")


# endregion


async def test_timescale(time_databases: MartenDatabases, options: StoreOptions) -> None:
    store = DocumentStore(time_databases.new(None), options)
    # region sample_hypertable
    store.documents.register(
        Reading,
        partition_by=Hypertable(
            "taken_at",
            chunk=timedelta(days=1),
            compress_after=timedelta(days=30),
            retain_for=timedelta(days=365),
            aggregates=[ContinuousAggregate(name="hourly", every="1 hour", select="count(*) as readings")],
        ),
    )
    # endregion
    store.projections.add(Readings(), ProjectionLifecycle.INLINE)
    async with store, store.lightweight_session() as session:
        now = datetime.now(UTC)
        session.store(Reading(sensor="attic", taken_at=now, value=21.5))
        session.events.start_stream(None, ReadingTaken(sensor="attic", taken_at=now, value=21.5))
        await session.save_changes()


# region sample_vector_document
class Article(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    body: str
    embedding: list[float]


# endregion


async def test_vectors(vector_databases: MartenDatabases, options: StoreOptions) -> None:
    store = DocumentStore(vector_databases.new(None), options)
    # region sample_vector_index
    store.documents.register(Article, indexes=[FullTextIndex("body"), VectorIndex("embedding", dimensions=3)])
    # endregion
    async with store, store.lightweight_session() as session:
        session.store(Article(body="Foxes in winter", embedding=[1, 0, 0]), Article(body="Summer", embedding=[0, 1, 0]))
        await session.save_changes()
        vector = [0.9, 0.1, 0]
        # region sample_vector_search
        a = fields(Article)
        for match in await session.query(Article).vector_search(a.embedding, vector, limit=5):
            print(match.document.body, match.distance)
        await session.query(Article).vector_search(a.embedding, vector, distance=VectorDistance.L2)
        # endregion
        # region sample_hybrid_search
        for found in await session.query(Article).hybrid_search(text_search(a, "winter"), a.embedding, vector):
            print(found.document.body, found.score)
        # endregion


# region sample_spatial_document
class Shop(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    name: str
    location: Point


# endregion


async def test_spatial(spatial_databases: MartenDatabases, options: StoreOptions) -> None:
    store = DocumentStore(spatial_databases.new(None), options)
    # region sample_spatial_index
    store.documents.register(Shop, indexes=[SpatialIndex("location")])
    # endregion
    async with store, store.lightweight_session() as session:
        session.store(Shop(name="Pike", location=Point.at(-122.34, 47.61)))
        await session.save_changes()
        # region sample_spatial_query
        s = fields(Shop)
        here, place = Point.at(-122.33, 47.61), spatial(s.location)  # longitude first
        nearby = (
            await session.query(Shop)
            .where(place.is_within(5000, of=here))  # metres
            .order_by(place.distance_to(here))
            .to_list()
        )
        # endregion
        assert len(nearby) == 1
        # region sample_spatial_area
        area = Polygon(coordinates=[[(-123, 47), (-122, 47), (-122, 48), (-123, 48), (-123, 47)]])
        inside = await session.query(Shop).where(place.intersects(area)).count()
        # endregion
        assert inside == 1


# region sample_session_listener
class AuditRecord(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    user: str | None


class Audit(SessionListener):
    @override
    async def before_save_changes(self, session: DocumentSession) -> None:
        session.store(AuditRecord(user=session.metadata.last_modified_by))

    @override
    async def after_commit(self, session: DocumentSession, changes: ChangeSet) -> None:
        print(len(changes.inserted), len(changes.updated), len(changes.deleted), len(changes.events))

    @override
    def document_loaded(self, document: BaseModel) -> None:
        print("loaded", document)

    @override
    def document_added(self, document: BaseModel) -> None:
        print("added", document)


# endregion


async def test_listeners(dsn: str, options: StoreOptions) -> None:
    # region sample_register_listeners
    store = DocumentStore(dsn, replace(options, listeners=(Audit(),)))
    # endregion
    async with store:
        # region sample_listener_of_session
        async with store.lightweight_session(listeners=[Audit()]) as session:
            session.store(Customer(name="Alice"))
            await session.save_changes()
        # endregion
        async with store.query_session() as session:
            assert await session.query(AuditRecord).count() == 2


async def test_telemetry(dsn: str, options: StoreOptions) -> None:
    # region sample_telemetry
    telemetry = TelemetryOptions(track_connections=TrackLevel.NORMAL, event_counters=True)
    store = DocumentStore(dsn, replace(options, telemetry=telemetry))
    # endregion
    async with store, store.query_session() as session:
        assert await session.query(Customer).count() == 0
        # region sample_request_count
        print(session.request_count)  # how many statements this session has sent
        # endregion


async def test_health(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    store.projections.snapshot(Catalogue, SnapshotLifecycle.ASYNC)
    async with store:
        # region sample_health
        checks = [
            ProjectionLagCheck(store, max_event_lag=500, max_same_lag_time=timedelta(minutes=1)),
            HighWaterCheck(store, stale_after=timedelta(seconds=30)),
            ParkedIdentitiesCheck(store),
        ]
        reports = [await check() for check in checks]
        is_healthy = all(report.status is not HealthStatus.UNHEALTHY for report in reports)
        # endregion
        assert is_healthy


def test_command_line(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    store.documents.register(Customer)
    # region sample_run_cli
    exit_code = run(store, ["db-apply"])
    # endregion
    assert exit_code == 0


async def test_dotnet_names(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    # region sample_dotnet_names
    store.documents.register(Customer, alias="client", dotnet_type="Shop.Client, Shop")
    store.events.register_as("invoice_mailed", InvoiceSent, dotnet_type="Shop.InvoiceMailed, Shop")
    # endregion
    async with store, store.lightweight_session() as session:
        session.store(Customer(name="Alice"))
        session.events.start_stream(None, InvoiceSent(total=1))
        await session.save_changes()


def test_npgsql() -> None:
    # region sample_npgsql
    text = "Host=db.example.com;Database=shop;Username=app;Command Timeout=5"
    options = StoreOptions(command_timeout=command_timeout_of(text))
    store = DocumentStore(from_npgsql(text), options)

    assert to_npgsql("host=db.example.com dbname=shop") == "Host=db.example.com;Database=shop"
    # endregion
    assert store.options.command_timeout == timedelta(seconds=5)


def test_configuration_errors() -> None:
    with pytest.raises(ConfigurationError):
        DocumentStore("", StoreOptions()).documents.register(Customer, indexes=[Index("nope")])
