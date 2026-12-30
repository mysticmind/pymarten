"""Indexes that are built while others write to the table."""

import asyncio
import logging
from typing import Any
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    ConfigurationError,
    DocumentStore,
    FullTextIndex,
    GinIndex,
    Index,
    ManagedTenantPartitions,
    SchemaMigrationError,
    StoreOptions,
    TagQuery,
    TagStorage,
    TenancyStyle,
)
from tests.database import MartenDatabases

INDEX = "mt_doc_item_idx_name"


class Item(BaseModel):
    id: int
    name: str
    parts: list[str] = []


class Database:
    def __init__(self, conninfo: str) -> None:
        self.conninfo = conninfo
        self.schema = f"concurrent_{uuid4().hex}"

    def store(self, *indexes: Any, split: bool = False, **options: Any) -> DocumentStore:  # noqa: ANN401
        if split:
            options |= {"tenancy": TenancyStyle.CONJOINED, "partition_tenants": ManagedTenantPartitions()}
        settings = {"auto_create": AutoCreate.CREATE_OR_UPDATE, **options}
        store = DocumentStore(self.conninfo, StoreOptions(schema=self.schema, **settings))
        store.documents.register(Item, indexes=indexes)
        return store

    async def connect(self) -> psycopg.AsyncConnection[Any]:
        connection = await psycopg.AsyncConnection.connect(self.conninfo)
        await connection.execute(sql.SQL("set search_path to {}").format(sql.Identifier(self.schema)))
        await connection.commit()
        return connection

    async def indexes(self) -> dict[str, bool]:
        """The names of all indexes but the primary keys, and whether they can be used."""
        async with await self.connect() as connection:
            cursor = await connection.execute(
                "select relname, indisvalid from pg_index join pg_class c on c.oid = indexrelid"
                " where relnamespace = current_schema()::regnamespace and not indisprimary order by 1"
            )
            return dict(await cursor.fetchall())


@pytest.fixture
def database(marten_databases: MartenDatabases) -> Database:
    return Database(marten_databases.empty())


async def fill(database: Database, *names: str, split: bool = False) -> None:
    """Make a table without the index."""
    async with database.store(split=split) as store:
        tenants = ["acme", "beta"] if split else [None]
        if split:
            await store.storage.add_tenants(["acme", "beta"])
        for tenant in tenants:
            async with store.lightweight_session(tenant=tenant) as session:
                session.store(*(Item(id=i, name=name) for i, name in enumerate(names or ("a", "b"), 1)))
                await session.save_changes()


@pytest.mark.parametrize("split", [False, True])
async def test_writers_go_on_while_an_index_is_built(database: Database, split: bool) -> None:
    await fill(database, split=split)
    store = database.store(Index("name", concurrent=True), split=split)
    planned = await store.storage.create_migration()
    assert planned
    assert not planned.updates
    assert "index concurrently" in planned.update_sql
    async with await database.connect() as writer:
        await writer.execute("update mt_doc_item set mt_last_modified = now()")
        building = asyncio.create_task(store.storage.apply_all_configured_changes_to_database())
        await asyncio.sleep(0.5)
        assert not building.done()
        other = database.store(split=split, auto_create=AutoCreate.NONE)
        async with asyncio.timeout(5), other, other.lightweight_session(tenant="acme" if split else None) as session:
            for number in range(9, 30):
                session.store(Item(id=number, name="new"))
                await session.save_changes()
                await asyncio.sleep(0.05)
        assert not building.done()
        await writer.commit()
    await building
    built = await database.indexes()
    assert built[INDEX]
    assert all(built.values())
    assert sum(INDEX in name for name in built) == (3 if split else 1)
    await store.storage.assert_database_matches_configuration()
    assert not await store.storage.apply_all_configured_changes_to_database()
    # Without the option it is the same index.
    assert not await database.store(Index("name"), split=split).storage.create_migration()
    if split:
        await store.storage.add_tenants(["late"])
        built = await database.indexes()
        assert len(built) == 4
        assert all(built.values())
        await store.storage.assert_database_matches_configuration()


@pytest.mark.parametrize("split", [False, True])
async def test_an_unfinished_index_is_built_again(database: Database, split: bool) -> None:
    await fill(database, split=split)
    store = database.store(Index("name", concurrent=True), split=split)
    async with await database.connect() as writer:
        # In the last partition, so that there is something to continue with.
        table = sql.Identifier("mt_doc_item_beta" if split else "mt_doc_item")
        await writer.execute(sql.SQL("update {} set mt_last_modified = now()").format(table))
        building = asyncio.create_task(store.storage.apply_all_configured_changes_to_database())
        await asyncio.sleep(0.5)
        building.cancel()
        with pytest.raises(asyncio.CancelledError):
            await building
    left = await database.indexes()
    assert not all(left.values())
    assert len(left) == (3 if split else 1)
    assert await store.storage.create_migration()
    await store.storage.apply_all_configured_changes_to_database()
    assert (await database.indexes())[INDEX]
    await store.storage.assert_database_matches_configuration()


async def test_several_can_ask_for_the_same_index(database: Database) -> None:
    await fill(database)
    stores = [database.store(Index("name", concurrent=True)) for _ in range(4)]
    async with asyncio.timeout(30):
        await asyncio.gather(*(store.storage.apply_all_configured_changes_to_database() for store in stores))
    assert (await database.indexes())[INDEX]


async def test_an_index_that_cannot_be_built(database: Database) -> None:
    await fill(database, "same", "same")
    store = database.store(Index("name", unique=True, concurrent=True), Index("parts"))
    with pytest.raises(SchemaMigrationError, match="could not be built, unlike all else"):
        await store.storage.apply_all_configured_changes_to_database()
    assert [*await database.indexes()] == ["mt_doc_item_idx_parts"]


async def test_the_first_use_only_warns(database: Database, caplog: pytest.LogCaptureFixture) -> None:
    indexes = Index("name", concurrent=True), GinIndex("parts", concurrent=True), FullTextIndex(concurrent=True)
    await fill(database)
    with caplog.at_level(logging.WARNING, "pymarten"):
        async with database.store(*indexes) as store, store.query_session() as session:
            assert await session.query(Item).count() == 2
    assert sum("is missing" in message for message in caplog.messages) == 3
    assert not await database.indexes()
    await store.storage.apply_all_configured_changes_to_database()
    assert len(await database.indexes()) == 3
    await store.storage.assert_database_matches_configuration()


async def test_a_new_table_gets_its_indexes_at_once(database: Database) -> None:
    async with database.store(Index("name", concurrent=True)) as store, store.query_session() as session:
        await session.query(Item).count()
    assert await database.indexes() == {INDEX: True}


async def test_a_changed_index_replaces_the_old_one(database: Database) -> None:
    await database.store(Index("name", name="own")).storage.apply_all_configured_changes_to_database()
    store = database.store(Index("name", name="own", descending=True, concurrent=True))
    await store.storage.apply_all_configured_changes_to_database()
    assert await database.indexes() == {"own": True}
    await store.storage.assert_database_matches_configuration()


STORAGE = "EventSourcingTests.dcb_tag_storage_regressions"
TENANTS = "TenantPartitionedEventsTests.Bug_5268_concurrent_tag_index_under_partitioning"


class Student(RootModel[str]):
    pass


class Enrolled(BaseModel):
    student: Student


@pytest.mark.baseline(
    f"{STORAGE}.turning_hstore_on_adds_the_index_by_default",
    f"{STORAGE}.the_tag_index_can_be_built_without_blocking_writes",
    f"{STORAGE}.a_concurrently_built_tag_index_is_not_drift",
    f"{STORAGE}.the_concurrent_index_works_under_archived_stream_partitioning",
    f"{STORAGE}.tag_queries_still_work_once_the_index_is_built_out_of_band",
    f"{TENANTS}.the_tag_index_is_built_concurrently_across_every_tenant_partition",
    f"{TENANTS}.a_concurrently_built_tag_index_is_not_drift",
    f"{TENANTS}.a_tenant_added_after_the_index_gets_its_own_partition_index",
    f"{TENANTS}.the_blocking_build_is_unchanged",
)
@pytest.mark.parametrize("concurrent", [False, True])
@pytest.mark.parametrize("split", [None, "archived", "tenants"])
async def test_the_index_of_tags(database: Database, split: str | None, concurrent: bool) -> None:
    options: dict[str, Any] = {}
    if split == "archived":
        options = {"partition_archived_streams": True}
    if split == "tenants":
        options = {"tenancy": TenancyStyle.CONJOINED, "partition_events_by_tenant": True}
    tenant = "acme" if split == "tenants" else None

    async def enroll(store: DocumentStore, tenant: str | None) -> int:
        async with store.lightweight_session(tenant=tenant) as session:
            session.events.append(uuid4(), Enrolled(student=Student("ann")))
            await session.save_changes()
            if store.options.tag_storage is TagStorage.TABLES:
                return 0
            return len(await session.events.query_by_tags(TagQuery(Student("ann"))))

    store = database.store(**options)
    store.events.register(Enrolled)
    async with store:
        if tenant:
            await store.storage.add_tenants([tenant, "beta"])
        await enroll(store, tenant)
    store = database.store(tag_storage=TagStorage.HSTORE, build_tag_index_concurrently=concurrent, **options)
    store.events.register(Enrolled)
    store.events.register_tag(Student, "student")
    store.events.tag_with(Enrolled, lambda event: event.student)
    planned = await store.storage.create_migration()
    assert ("concurrently idx_mt_events_tags" in planned.update_sql) == (concurrent and split is None)
    assert ("index concurrently" in planned.update_sql) == concurrent
    await store.storage.apply_all_configured_changes_to_database()
    assert (await database.indexes())["idx_mt_events_tags"]
    async with store:
        assert await enroll(store, tenant) == 1
        if tenant:
            await store.storage.add_tenants(["late"])
            assert await enroll(store, "late") == 1
        assert all((await database.indexes()).values())
        await store.storage.assert_database_matches_configuration()


TAG_SETTINGS = """
with recursive parts (oid) as (
    select 'idx_mt_events_tags'::regclass::oid
    union all select inhrelid from pg_inherits join parts on inhparent = parts.oid
)
select oid, reloptions from parts join pg_class using (oid) where relkind = 'i' order by oid
"""
FASTUPDATE = "EventSourcingTests.hstore_tag_index_fastupdate"


@pytest.mark.baseline(
    f"{FASTUPDATE}.a_new_index_has_it_off",
    f"{FASTUPDATE}.an_existing_index_is_changed_and_not_rebuilt",
    f"{FASTUPDATE}.an_index_left_to_the_operator_is_left_alone",
)
@pytest.mark.parametrize("ignored", [False, True])
@pytest.mark.parametrize("split", [False, True])
async def test_the_index_of_tags_has_no_list_of_new_entries(database: Database, *, split: bool, ignored: bool) -> None:
    def store(**more: Any) -> DocumentStore:  # noqa: ANN401
        store = database.store(tag_storage=TagStorage.HSTORE, partition_archived_streams=split, **more)
        store.events.register(Enrolled)
        store.events.register_tag(Student, "student")
        store.events.tag_with(Enrolled, lambda event: event.student)
        return store

    async def settings() -> dict[int, list[str] | None]:
        async with await database.connect() as connection:
            return dict(await (await connection.execute(TAG_SETTINGS)).fetchall())

    async with store() as created:
        await created.storage.apply_all_configured_changes_to_database()
    assert list((await settings()).values()) == [["fastupdate=off"]] * (2 if split else 1)

    async with await database.connect() as connection:  # As before Marten 10.8.
        await connection.execute("drop index idx_mt_events_tags")
        await connection.execute("create index idx_mt_events_tags on mt_events using gin (tags)")
    old = await settings()
    assert set(old.values()) == {None}

    async with store(ignored_event_indexes=frozenset({"idx_mt_events_tags"} if ignored else ())) as later:
        planned = await later.storage.create_migration()
        assert "create index" not in planned.update_sql.lower()
        assert ("reset (fastupdate)" in planned.rollback_sql) != ignored
        applied = await later.storage.apply_all_configured_changes_to_database()
        assert bool(applied) != ignored
        await later.storage.assert_database_matches_configuration()
        assert not await later.storage.apply_all_configured_changes_to_database()
        async with later.lightweight_session() as session:
            session.events.append(uuid4(), Enrolled(student=Student("ann")))
            await session.save_changes()
            assert len(await session.events.query_by_tags(TagQuery(Student("ann")))) == 1
    assert await settings() == (old if ignored else {key: ["fastupdate=off"] for key in old})


def test_the_tag_index_needs_its_storage() -> None:
    with pytest.raises(ConfigurationError, match="HSTORE"):
        StoreOptions(build_tag_index_concurrently=True)
