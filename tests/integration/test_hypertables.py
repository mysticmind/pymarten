"""Tables that TimescaleDB splits by time."""

from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import psycopg
import pytest
from pydantic import BaseModel
from sqlalchemy import Column, DateTime, Double, MetaData, String, Table

from pymarten import (
    AutoCreate,
    BulkInsertMode,
    ConfigurationError,
    ContinuousAggregate,
    DocumentStore,
    FlatTableProjection,
    Hypertable,
    ProjectionLifecycle,
    StoreOptions,
    TenancyStyle,
    fields,
)
from tests.database import MartenDatabases

DOCUMENTS = "Marten.TimescaleDB.Tests.document_hypertable_tests"
PROJECTIONS = "Marten.TimescaleDB.Tests.projection_hypertable_tests"
START = datetime(2026, 3, 1, 12, tzinfo=UTC)


class AuditEntry(BaseModel):
    id: int
    created_at: datetime
    action: str = "looked"


class Measured(BaseModel):
    captured_at: datetime
    value: float


AUDITS = Hypertable(
    "created_at",
    chunk=timedelta(days=1),
    compress_after=timedelta(days=30),
    segment_by=["mt_dotnet_type"],
    retain_for=timedelta(days=36500),
    aggregates=[ContinuousAggregate(name="audits_each_day", every="1 day", select="count(*) as entries")],
)
e = fields(AuditEntry)


class Metrics(FlatTableProjection):
    table = Table(
        "sensor_metrics",
        MetaData(),
        Column("captured_at", DateTime(timezone=True), primary_key=True),
        Column("value", Double, nullable=False),
    )
    hypertable = Hypertable(
        "captured_at",
        chunk=timedelta(hours=1),
        compress_after=timedelta(days=30),
        retain_for=timedelta(days=365),
        aggregates=[
            ContinuousAggregate(name="hourly_metrics", every="1 hour", select="avg(value) as avg_val"),
        ],
    )

    def __init__(self) -> None:
        super().__init__()
        self.project(Measured, key="captured_at").map("value")


@pytest.fixture
def options() -> StoreOptions:
    return StoreOptions(schema=f"times_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE)


@pytest.fixture
async def store(time_databases: MartenDatabases, options: StoreOptions) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(time_databases.empty(), options) as store:
        store.documents.register(AuditEntry, partition_by=AUDITS)
        yield store


async def rows(store: DocumentStore, query: str) -> list[Any]:
    async with store.query_session() as session, session._connection() as connection:
        return await (await connection.execute(query.encode())).fetchall()


async def totals(store: DocumentStore, view: str, columns: str) -> list[Any]:
    name = f"{store.options.schema}.{view}"
    async with store.query_session() as session, session._connection() as connection:
        await connection.set_autocommit(True)
        await connection.execute("call refresh_continuous_aggregate(%s, null, null)", (name,))
        await connection.set_autocommit(False)
    return await rows(store, f"select {columns} from {name} order by bucket")  # noqa: S608


async def hypertables(store: DocumentStore) -> list[Any]:
    query = "select hypertable_name, num_chunks from timescaledb_information.hypertables where hypertable_schema = "
    return await rows(store, f"{query}'{store.options.schema}'")


@pytest.mark.baseline(
    f"{DOCUMENTS}.document_table_is_a_hypertable",
    f"{DOCUMENTS}.created_at_is_part_of_the_primary_key",
    f"{DOCUMENTS}.database_matches_configuration_after_conversion",
    f"{DOCUMENTS}.full_document_lifecycle_store_load_update_delete",
    f"{DOCUMENTS}.linq_query_over_hypertable_documents",
)
async def test_documents(store: DocumentStore) -> None:
    await store.storage.apply_all_configured_changes_to_database()
    assert not await store.storage.create_migration()
    entries = [AuditEntry(id=i, created_at=START + timedelta(days=i)) for i in range(1, 6)]
    async with store.lightweight_session() as session:
        session.store(*entries)
        await session.save_changes()
        assert await hypertables(store) == [("mt_doc_auditentry", 5)]
        entries[2].action = "changed"
        session.store(entries[2])
        session.delete(AuditEntry, 5)
        await session.save_changes()
        assert await session.load(AuditEntry, 3) == entries[2]
        assert await session.load(AuditEntry, 5) is None
        later = session.query(AuditEntry).where(e.created_at > START + timedelta(days=2)).order_by(e.id)
        assert await later.to_list() == entries[2:4]
    more = [AuditEntry(id=i, created_at=START + timedelta(days=i), action="bulk") for i in range(3, 9)]
    await store.bulk_insert(more, mode=BulkInsertMode.OVERWRITE_EXISTING)
    async with store.query_session() as session:
        assert await session.query(AuditEntry).where(e.action == "bulk").count() == 6
        assert await session.query(AuditEntry).count() == 8
    assert not await store.storage.create_migration()
    await store.storage.assert_database_matches_configuration()
    schema = store.options.schema
    key = "select pg_get_constraintdef(oid) from pg_constraint where contype = 'p' and conrelid = "
    assert await rows(store, f"{key}'{schema}.mt_doc_auditentry'::regclass") == [("PRIMARY KEY (id, created_at)",)]
    jobs = "select proc_name from timescaledb_information.jobs where hypertable_schema = "
    found = {name for (name,) in await rows(store, f"{jobs}'{schema}'")}
    assert {"policy_compression", "policy_retention"} <= found
    assert await totals(store, "audits_each_day", "entries") == [(1,)] * 8


async def test_a_table_with_documents_is_converted(time_databases: MartenDatabases, options: StoreOptions) -> None:
    conninfo = time_databases.empty()
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(AuditEntry)
        async with store.lightweight_session() as session:
            session.store(*(AuditEntry(id=i, created_at=START + timedelta(days=i)) for i in range(1, 4)))
            await session.save_changes()
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(AuditEntry, partition_by=AUDITS)
        migration = await store.storage.create_migration()
        assert migration
        assert not migration.creates_only
        await store.storage.apply_all_configured_changes_to_database()
        assert not await store.storage.create_migration()
        async with store.query_session() as session:
            assert await session.query(AuditEntry).count() == 3
        assert await hypertables(store) == [("mt_doc_auditentry", 3)]


async def test_a_view_can_be_added(time_databases: MartenDatabases, options: StoreOptions) -> None:
    conninfo = time_databases.empty()
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(AuditEntry, partition_by=Hypertable("created_at"))
        await store.storage.apply_all_configured_changes_to_database()
    async with DocumentStore(conninfo, options) as store:
        store.documents.register(AuditEntry, partition_by=AUDITS)
        migration = await store.storage.apply_all_configured_changes_to_database()
        assert [update.split()[:3] for update in migration.updates] == [["create", "materialized", "view"]]
        with psycopg.connect(conninfo) as connection:
            connection.execute(migration.rollback_sql.encode())
        assert (await store.storage.create_migration()).updates == migration.updates


async def test_tenants(time_databases: MartenDatabases, options: StoreOptions) -> None:
    async with DocumentStore(time_databases.empty(), options) as store:
        store.documents.register(AuditEntry, tenancy=TenancyStyle.CONJOINED, soft_deleted=True, partition_by=AUDITS)
        for tenant in ("one", "two"):
            async with store.lightweight_session(tenant=tenant) as session:
                session.store(AuditEntry(id=1, created_at=START, action=tenant))
                await session.save_changes()
        async with store.lightweight_session(tenant="one") as session:
            session.delete(AuditEntry, 1)
            await session.save_changes()
            assert await session.query(AuditEntry).to_list() == []
        async with store.query_session(tenant="two") as session:
            assert (await session.query(AuditEntry).one()).action == "two"
        assert not await store.storage.create_migration()


@pytest.mark.baseline(
    f"{PROJECTIONS}.timescaledb_extension_is_created",
    f"{PROJECTIONS}.projection_table_is_a_hypertable",
    f"{PROJECTIONS}.compression_and_retention_policies_are_registered",
    f"{PROJECTIONS}.continuous_aggregate_is_created",
    f"{PROJECTIONS}.reapplying_changes_is_idempotent",
    f"{PROJECTIONS}.database_matches_configuration_after_conversion",
    f"{PROJECTIONS}.projection_writes_land_in_the_hypertable",
)
@pytest.mark.parametrize("apply_first", [True, False])
async def test_projections(time_databases: MartenDatabases, options: StoreOptions, apply_first: bool) -> None:
    async with DocumentStore(time_databases.empty(), options) as store:
        store.projections.add(Metrics(), ProjectionLifecycle.INLINE)
        if apply_first:
            await store.storage.apply_all_configured_changes_to_database()
            assert not await store.storage.create_migration()
        async with store.lightweight_session() as session:
            measured = [Measured(captured_at=START + timedelta(minutes=20 * i), value=i) for i in range(4)]
            session.events.start_stream(uuid4(), *measured)
            await session.save_changes()
        assert await hypertables(store) == [("sensor_metrics", 2)]
        schema = store.options.schema
        assert await totals(store, "hourly_metrics", "avg_val") == [(1,), (3,)]
        jobs = "select proc_name from timescaledb_information.jobs where hypertable_schema = "
        found = {name for (name,) in await rows(store, f"{jobs}'{schema}'")}
        assert {"policy_compression", "policy_retention"} <= found
        assert not await store.storage.create_migration()


@pytest.mark.baseline(
    "Marten.TimescaleDB.Tests.projection_hypertable_validation_tests"
    ".throws_a_helpful_error_when_time_column_is_not_the_primary_key"
)
def test_the_time_has_to_be_the_key() -> None:
    class ByStream(FlatTableProjection):
        table = Table(
            "by_stream", MetaData(), Column("id", String, primary_key=True), Column("at", DateTime(timezone=True))
        )
        hypertable = Hypertable("at")

    with pytest.raises(ConfigurationError, match="can only be split by at if that is its key, not id"):
        ByStream()


async def test_wrong_settings(marten_databases: MartenDatabases, options: StoreOptions) -> None:
    for wrong in (
        lambda: Hypertable("at", chunk=timedelta()),
        lambda: Hypertable("at", segment_by=["id"]),
        lambda: ContinuousAggregate(name="No good", every="1 day", select="count(*)"),
        lambda: ContinuousAggregate(name="fine", every="1 day", select=""),
        lambda: Hypertable("at", aggregates=[ContinuousAggregate(name="a", every="1 day", select="1")] * 2),
    ):
        with pytest.raises(ConfigurationError):
            wrong()
    async with DocumentStore(marten_databases.empty(), options) as store:
        with pytest.raises(ConfigurationError, match="needs to be a time"):
            store.documents.register(AuditEntry, partition_by=Hypertable("action"))
