"""Document tables that are split into partitions."""

import asyncio
from collections.abc import AsyncIterator, Callable, Mapping
from datetime import UTC, date, datetime
from enum import Enum
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import BaseModel, Field

from pymarten import (
    AutoCreate,
    BulkInsertMode,
    Concurrency,
    ConfigurationError,
    DocumentAlreadyExistsError,
    DocumentNotFoundError,
    DocumentStore,
    DocumentVersionError,
    ForeignKey,
    HashPartitions,
    Index,
    ListPartitions,
    Metadata,
    Period,
    RangePartitions,
    RollingPartitions,
    SchemaMigrationError,
    SchemaMismatchError,
    StoreOptions,
    TenancyStyle,
)
from pymarten.partitioning import Partitions
from tests.database import MartenDatabases
from tests.loose import fields

CONFIGURATION = "CoreTests.partitioning_configuration"
ROLLING = "CoreTests.rolling_range_partitioning"
KEYS = "CoreTests.partitioning_and_foreign_keys"
MIGRATIONS = "CoreTests.partitioning_migrations"
CONJOINED = TenancyStyle.CONJOINED


class Status(Enum):
    NEW = 0
    DONE = 1


class Box(BaseModel):
    size: int = 0


class Part(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = "bolt"
    age: int = 0
    status: Status = Status.NEW
    made: datetime = datetime(2026, 7, 10, tzinfo=UTC)
    box: Box = Box()
    sizes: list[int] = []
    owner_id: UUID | None = None
    note: str | None = None


class Owner(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = "bolt"


p = fields(Part)
TENANTS = HashPartitions(Metadata.TENANT_ID, ["a"])
AGES = RangePartitions("age", {"young": (0, 20), "Older": (20, 70)})


class Database:
    """One schema, used by stores with different configurations."""

    def __init__(self, conninfo: str) -> None:
        self.conninfo = conninfo
        self.schema = f"partitions_{uuid4().hex}"

    def store(self, partition_by: Any = None, **settings: Any) -> DocumentStore:  # noqa: ANN401
        store = DocumentStore(self.conninfo, StoreOptions(schema=self.schema, auto_create=AutoCreate.CREATE_OR_UPDATE))
        store.documents.register(Part, partition_by=partition_by, **settings)
        return store

    async def apply(self, partition_by: Any = None, **settings: Any) -> None:  # noqa: ANN401
        store = self.store(partition_by, **settings)
        await store.storage.apply_all_configured_changes_to_database()
        await store.storage.assert_database_matches_configuration()

    def execute(self, query: str) -> list[Any]:
        with psycopg.connect(self.conninfo) as connection:
            connection.execute(sql.SQL("set search_path to {}").format(sql.Identifier(self.schema)))
            cursor = connection.execute(query.encode())
            return cursor.fetchall() if cursor.description else []

    def partitions(self, table: str = "mt_doc_part") -> dict[str, int]:
        """How many rows there are in each."""
        found = self.execute(
            f"select inhrelid::regclass::text from pg_inherits where inhparent = '{table}'::regclass order by 1"  # noqa: S608
        )
        rows = {name: self.execute(f"select count(*) from {name}")[0][0] for (name,) in found}  # noqa: S608
        return {name.removeprefix(f"{table}_"): count for name, count in rows.items()}


@pytest.fixture
def database(marten_databases: MartenDatabases) -> Database:
    return Database(marten_databases.empty())


async def save(store: DocumentStore, *documents: BaseModel, tenant: str | None = None) -> None:
    async with store.lightweight_session(tenant=tenant) as session:
        session.store(*documents)
        await session.save_changes()


async def names(store: DocumentStore, tenant: str | None = None) -> list[str]:
    async with store.query_session(tenant=tenant) as session:
        return list(await session.query(Part).order_by(p.name).select(p.name).to_list())


@pytest.mark.baseline(
    "CoreTests.partitioning_documents_on_duplicate_fields.use_duplicated_fields_as_partitioning",
    "CoreTests.partitioning_by_hash_on_id.try_it_out",
)
@pytest.mark.parametrize(
    ("partition_by", "expected"),
    [
        (AGES, {"young": 1, "older": 1, "default": 1}),
        (ListPartitions("status", {"open": Status.NEW}), {"open": 2, "default": 1}),
        (ListPartitions("name", {"nuts": ["nut", "it's"], "bolts": "bolt"}), {"nuts": 2, "bolts": 1, "default": 0}),
        (RangePartitions("box.size", {"small": (0, 5)}), {"small": 2, "default": 1}),
        (HashPartitions("id", ["one"]), {"one": 3}),
        (RangePartitions("made", {"h1": (datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 7, 1, tzinfo=UTC))}), None),
    ],
)
async def test_documents_go_where_they_belong(
    database: Database, partition_by: Partitions, expected: Mapping[str, int] | None
) -> None:
    parts = [
        Part(name="bolt", age=5, box=Box(size=9)),
        Part(name="nut", age=20, status=Status.DONE),
        Part(name="it's", age=99),
    ]
    async with database.store(partition_by) as store:
        await save(store, *parts)
        assert await names(store) == ["bolt", "it's", "nut"]
        async with store.query_session() as session:
            assert await session.load(Part, parts[0].id) == parts[0]
    assert database.partitions() == (expected or {"h1": 0, "default": 3})
    await database.apply(partition_by)


@pytest.fixture(params=list(Concurrency), ids=lambda kind: kind.name.lower())
async def aged(database: Database, request: pytest.FixtureRequest) -> AsyncIterator[DocumentStore]:
    async with database.store(AGES, concurrency=request.param) as store:
        yield store


async def test_a_document_moves_when_it_changes(aged: DocumentStore, database: Database) -> None:
    part = Part(age=5)
    await save(aged, part)
    for age, where in ((30, "older"), (90, "default"), (10, "young"), (11, "young")):
        async with aged.lightweight_session() as session:
            loaded = await session.load(Part, part.id)
            assert loaded is not None
            loaded.age = age
            session.store(loaded)
            await session.save_changes()
        found = database.partitions()
        assert (sum(found.values()), found[where]) == (1, 1)

    async with aged.lightweight_session() as session:
        loaded = await session.query(Part).one()
        loaded.age = 40
        session.update(loaded)
        await session.save_changes()
        session.patch_where(Part, p.age == 40).set(p.age, 3)
        await session.save_changes()
    assert database.partitions() == {"young": 1, "older": 0, "default": 0}


async def test_a_document_that_changes_twice_at_once(database: Database) -> None:
    part = Part(age=5)
    async with database.store(AGES) as store, store.lightweight_session() as session:
        for age in (5, 30, 6, 99):
            session.store(part.model_copy(update={"age": age}))
        session.store(Part(age=7))
        await session.save_changes()
    assert database.partitions() == {"young": 1, "older": 0, "default": 1}


async def test_versions_still_protect_documents_that_move(database: Database) -> None:
    async with database.store(AGES, concurrency=Concurrency.OPTIMISTIC) as store:
        part = Part(age=5)
        await save(store, part)
        async with store.lightweight_session() as one, store.lightweight_session() as two:
            first, second = await one.load(Part, part.id), await two.load(Part, part.id)
            assert first
            assert second
            first.age, second.age = 30, 90
            one.store(first)
            two.store(second)
            await one.save_changes()
            with pytest.raises(DocumentVersionError):
                await two.save_changes()
    assert database.partitions() == {"young": 0, "older": 1, "default": 0}


@pytest.mark.parametrize("concurrency", list(Concurrency))
async def test_columns_without_values(database: Database, concurrency: Concurrency) -> None:
    duplicated = ["owner_id", "note", "made", "status"]
    async with database.store(AGES, concurrency=concurrency, duplicated=duplicated, metadata=True) as store:
        part, other = Part(), Part(owner_id=uuid4(), note="it's 100%")
        async with store.lightweight_session() as session:
            session.insert(part)
            session.store(other)
            await session.save_changes()
            query = session.query(Part).order_by(p.name)
            assert await query.where(p.owner_id.is_(None)).to_list() == [part]
            assert await query.where(p.note == "it's 100%").to_list() == [other]


async def test_a_late_revision_moves_nothing(database: Database) -> None:
    async with database.store(AGES, concurrency=Concurrency.REVISIONS) as store:
        part = Part(age=5)
        async with store.lightweight_session() as session:
            session.update_revision(part, 5)
            await session.save_changes()
            session.try_update_revision(part.model_copy(update={"age": 30}), 4)
            await session.save_changes()
        assert database.partitions() == {"young": 1, "older": 0, "default": 0}


async def test_copies_that_dotnet_leaves_when_storing(database: Database) -> None:
    """The version that counts is that of the latest copy."""
    async with database.store(AGES, concurrency=Concurrency.OPTIMISTIC) as store:
        part = Part(age=30)
        await save(store, part)
        database.execute(
            "insert into mt_doc_part (id, data, mt_last_modified, age)"
            " select id, data, now() - '1 minute'::interval, 5 from mt_doc_part"
        )
        async with store.lightweight_session() as session:
            loaded = await session.load(Part, part.id)
            assert loaded
            loaded.age = 6
            session.store(loaded)
            await session.save_changes()
            loaded.age = 5
            session.store(loaded)
            await session.save_changes()
        assert database.partitions() == {"young": 1, "older": 0, "default": 0}

        database.execute(
            "insert into mt_doc_part (id, data, mt_last_modified, age)"
            " select id, data, now() - '1 minute'::interval, 30 from mt_doc_part"
        )
        await store.bulk_insert([loaded], mode=BulkInsertMode.OVERWRITE_EXISTING)
        assert database.partitions() == {"young": 1, "older": 0, "default": 0}


async def test_an_id_is_taken_in_all_partitions(database: Database) -> None:
    async with database.store(AGES) as store:
        part = Part(age=5)
        await save(store, part)
        moved = part.model_copy(update={"age": 30})
        async with store.lightweight_session() as session:
            session.insert(moved)
            with pytest.raises(DocumentAlreadyExistsError):
                await session.save_changes()
        async with store.lightweight_session() as session:
            session.update(Part(age=5))
            with pytest.raises(DocumentNotFoundError):
                await session.save_changes()
        with pytest.raises(DocumentAlreadyExistsError):
            await store.bulk_insert([moved])
        twice = Part(age=1)
        with pytest.raises(DocumentAlreadyExistsError):
            await store.bulk_insert([twice, twice.model_copy(update={"age": 30})])
        assert database.partitions() == {"young": 1, "older": 0, "default": 0}

        await store.bulk_insert([moved, Part(age=90)], mode=BulkInsertMode.IGNORE_DUPLICATES)
        assert database.partitions() == {"young": 1, "older": 0, "default": 1}
        for name in ("moved", "changed"):
            moved.name = name
            await store.bulk_insert([moved], mode=BulkInsertMode.OVERWRITE_EXISTING)
            assert database.partitions() == {"young": 0, "older": 1, "default": 1}
            assert await names(store) == ["bolt", name]


@pytest.mark.parametrize("concurrency", [Concurrency.OPTIMISTIC, Concurrency.REVISIONS])
async def test_bulk_inserts_only_move_what_they_overwrite(database: Database, concurrency: Concurrency) -> None:
    async with database.store(AGES, concurrency=concurrency) as store:
        first, second = Part(age=1, name="first"), Part(age=2, name="second")
        await save(store, first, second)
        async with store.lightweight_session() as session:
            loaded = await session.load(Part, first.id)
            assert loaded
        await save(store, loaded.model_copy(update={"name": "changed"}))
        loaded.age = 30
        current = second.model_copy(update={"age": 31})
        await store.bulk_insert([loaded, current], mode=BulkInsertMode.OVERWRITE_IF_VERSION_MATCHES)
        assert await names(store) == ["changed", "second"]
    assert database.partitions() == {"young": 1, "older": 1, "default": 0}


async def test_copies_that_dotnet_leaves(database: Database) -> None:
    """.NET adds a row when the field of a document changes. The latest counts."""
    async with database.store(AGES) as store:
        part = Part(age=5)
        await save(store, part)
        database.execute(
            "insert into mt_doc_part (id, data, mt_last_modified, mt_dotnet_type, age)"
            """ select id, data || '{"Age": 30, "Name": "nut"}', now() + '1 second', mt_dotnet_type, 30"""
            " from mt_doc_part"
        )
        async with store.lightweight_session() as session:
            loaded = await session.load(Part, part.id)
            assert loaded
            assert loaded.name == "nut"
            loaded.name = "newer"
            session.update(loaded)
            await session.save_changes()
            session.delete(loaded)
            await session.save_changes()
    assert set(database.partitions().values()) == {0}


@pytest.mark.baseline(f"{CONFIGURATION}.actually_build_out_partitioned_tables")
@pytest.mark.parametrize("tenancy", list(TenancyStyle))
async def test_deleted_documents_have_their_own_partition(database: Database, tenancy: TenancyStyle) -> None:
    tenant = "acme" if tenancy is CONJOINED else None
    async with database.store(Metadata.DELETED, soft_deleted=True, tenancy=tenancy) as store:
        one, two = Part(name="one"), Part(name="two")
        await save(store, one, two, tenant=tenant)
        async with store.lightweight_session(tenant=tenant) as session:
            session.delete(one)
            session.delete_where(Part, p.name == "two")
            await session.save_changes()
            assert database.partitions() == {"default": 0, "deleted": 2}
            session.undo_delete_where(Part, p.name == "two")
            session.store(one)
            await session.save_changes()
            assert database.partitions() == {"default": 2, "deleted": 0}
            assert not await session.query(Part).only_deleted().exists()
        assert database.execute("select count(mt_deleted_at) from mt_doc_part") == [(0,)]


async def test_deleted_copies_that_dotnet_leaves(database: Database) -> None:
    """.NET adds a row when a deleted document is stored again."""
    async with database.store(Metadata.DELETED, soft_deleted=True) as store:
        one, two, three = (Part(name=name) for name in ("one", "two", "three"))
        await save(store, one, two, three)
        database.execute(
            "insert into mt_doc_part (id, data, mt_last_modified, mt_dotnet_type, mt_deleted, mt_deleted_at)"
            " select id, data, now() - '1 minute'::interval, mt_dotnet_type, true, now() - '1 minute'::interval"
            " from mt_doc_part"
        )
        async with store.lightweight_session() as session:
            # There is nothing to bring back.
            session.undo_delete_where(Part, p.name == "three")
            session.delete(one)
            session.delete_where(Part, p.name == "two")
            await session.save_changes()
            assert await session.query(Part).select(p.name).to_list() == ["three"]
            query = session.query(Part).only_deleted().order_by(p.name).select(p.name)
            assert await query.to_list() == ["one", "three", "two"]
            loaded = await session.load(Part, three.id)
            assert loaded == three
            session.hard_delete(three)
            await session.save_changes()
    assert database.partitions() == {"default": 0, "deleted": 2}


@pytest.mark.baseline(
    f"{CONFIGURATION}.configure_hash_partitioning_on_tenant_id",
    f"{CONFIGURATION}.configure_list_partitioning_on_tenant_id",
    f"{CONFIGURATION}.configure_range_partitioning_on_tenant_id",
    f"{CONFIGURATION}.configure_list_partitioning_with_external_managed_partitioins_on_tenant_id_with_global_policy",
    f"{CONFIGURATION}.configure_list_partitioning_with_external_managed_partitions_on_by_selective_policy",
    f"{CONFIGURATION}.cannot_query_within_child_collections_across_partition_tenants",
    "CoreTests.querying_against_conjoined_partitioning_with_tenant_id_and_subquery"
    ".do_not_bleed_tenant_data_because_of_select_queries",
    "CoreTests.tenancy_and_partitioning_regressions.can_apply_schema_with_optimistic_concurrency_and_partitioning",
)
@pytest.mark.parametrize(
    "partitions",
    [
        ListPartitions(Metadata.TENANT_ID, {"red": "Red", "blue": "Blue"}),
        HashPartitions(Metadata.TENANT_ID, ["h0", "h1"]),
        RangePartitions(Metadata.TENANT_ID, {"b": ("A", "C")}),
        ListPartitions(Metadata.TENANT_ID),
    ],
    ids=["list", "hash", "range", "external"],
)
async def test_tenants_in_partitions(
    database: Database, partitions: ListPartitions | HashPartitions | RangePartitions
) -> None:
    options = StoreOptions(
        schema=database.schema, auto_create=AutoCreate.CREATE_OR_UPDATE, partition_tenants=partitions
    )
    async with DocumentStore(database.conninfo, options) as store:
        store.documents.register(Part, tenancy=CONJOINED, concurrency=Concurrency.OPTIMISTIC)
        store.documents.register(Owner)
        shared = uuid4()
        for tenant, age in (("Red", 1), ("Blue", 2)):
            await save(store, Part(id=shared, name=tenant, sizes=[1, 9]), Owner(), tenant=tenant)
            await store.bulk_insert([Part(name=f"{tenant} {i}", age=age, sizes=[i]) for i in range(20)], tenant=tenant)
        async with store.query_session(tenant="Red") as session:
            assert {part.name.split()[0] for part in await session.query(Part).to_list()} == {"Red"}
            found = await session.query(Part).where(p.sizes.any(lambda size: size > 8)).to_list()
            assert (len(found), {part.name.split()[0] for part in found}) == (12, {"Red"})
            loaded = await session.load(Part, shared)
            assert loaded
            assert loaded.name == "Red"
    assert sum(database.partitions().values()) == 42
    with pytest.raises(psycopg.errors.UndefinedTable):
        database.execute("select * from mt_doc_owner_default")


@pytest.mark.baseline(
    f"{CONFIGURATION}.all_documents_are_soft_deleted_and_partitioned",
    f"{CONFIGURATION}.unique_index_on_partitioned_table_includes_partition_columns_in_ddl",
    f"{CONFIGURATION}.unique_index_on_soft_delete_partitioned_table_includes_partition_columns_in_ddl",
    f"{CONFIGURATION}.unique_index_does_not_duplicate_partition_columns_already_present",
    f"{CONFIGURATION}.unique_index_on_partitioned_table_can_be_applied_to_database",
)
@pytest.mark.parametrize(
    ("partitions", "index", "columns"),
    [
        (Metadata.DELETED, Index("name", name="own", unique=True), "((data ->> 'Name'::text)), mt_deleted"),
        (AGES, Index("age", name="own", unique=True), "age"),
        (
            HashPartitions(Metadata.TENANT_ID, ["a"]),
            Index("age", name="own", unique=True, per_tenant=True),
            "*, tenant_id",
        ),
        (HashPartitions(Metadata.TENANT_ID, ["a"]), Index("age", name="own", unique=True), "*, tenant_id"),
        (HashPartitions("id", ["a"]), Index("age", name="own", unique=True, descending=True), "* DESC, id"),
        (HashPartitions("id", ["a"]), Index("age", name="own"), "*"),
    ],
)
async def test_indexes_know_the_partitions(database: Database, partitions: Any, index: Index, columns: str) -> None:  # noqa: ANN401
    tenants = partitions is not Metadata.DELETED and partitions.field is Metadata.TENANT_ID
    index = Index(
        index.fields[0], name="own", unique=index.unique, per_tenant=index.per_tenant, descending=index.descending
    )
    settings: dict[str, Any] = {"tenancy": CONJOINED if tenants else TenancyStyle.SINGLE}
    await database.apply(partitions, indexes=[index], soft_deleted=partitions is Metadata.DELETED, **settings)
    [(found,)] = database.execute("select pg_get_indexdef('own'::regclass)")
    in_json = "(((data ->> 'Age'::text))::integer)"
    assert found.partition("USING btree ")[2].replace(" ", "") == f"({columns})".replace("*", in_json).replace(" ", "")


@pytest.mark.baseline(
    f"{KEYS}.from_partitioned_to_not_partitioned",
    f"{KEYS}.from_partitioned_to_partitioned",
    f"{KEYS}.partitioned_by_tenant_id_to_partitioned_to_tenant_id_and_tenant_id_is_sorted_first",
)
@pytest.mark.parametrize(
    ("own", "other", "expected"),
    [
        (Metadata.DELETED, None, "(owner_id) REFERENCES mt_doc_owner(id)"),
        (Metadata.DELETED, Metadata.DELETED, "(owner_id, mt_deleted) REFERENCES mt_doc_owner(id, mt_deleted)"),
        (HashPartitions("name", ["a"]),) * 2 + ("(owner_id, name) REFERENCES mt_doc_owner(id, name)",),
        (
            HashPartitions(Metadata.TENANT_ID, ["a"]),
            HashPartitions(Metadata.TENANT_ID, ["a", "b"]),
            "(tenant_id, owner_id) REFERENCES mt_doc_owner(tenant_id, id)",
        ),
    ],
)
async def test_foreign_keys_between_partitioned_tables(database: Database, own: Any, other: Any, expected: str) -> None:  # noqa: ANN401
    tenants = isinstance(own, HashPartitions) and own.field is Metadata.TENANT_ID
    tenancy = CONJOINED if tenants else TenancyStyle.SINGLE
    store = database.store(
        own, soft_deleted=own is Metadata.DELETED, tenancy=tenancy, foreign_keys=[ForeignKey("owner_id", Owner)]
    )
    store.documents.register(Owner, soft_deleted=other is Metadata.DELETED, partition_by=other, tenancy=tenancy)
    await store.storage.apply_all_configured_changes_to_database()
    await store.storage.assert_database_matches_configuration()
    [(found,)] = database.execute(
        "select pg_get_constraintdef(oid) from pg_constraint"
        " where contype = 'f' and conrelid = 'mt_doc_part'::regclass and conparentid = 0"
    )
    assert found == f"FOREIGN KEY {expected}"


@pytest.mark.baseline(f"{KEYS}.from_not_partitioned_to_partitioned")
async def test_a_foreign_key_that_cannot_be(database: Database) -> None:
    store = database.store(foreign_keys=[ForeignKey("owner_id", Owner)])
    store.documents.register(Owner, soft_deleted=True, partition_by=Metadata.DELETED)
    with pytest.raises(ConfigurationError, match="cannot refer to Owner, whose partitions are by mt_deleted"):
        await store.storage.apply_all_configured_changes_to_database()


@pytest.mark.baseline(
    f"{MIGRATIONS}.should_create_delta_for_adding_partitioning_period",
    f"{MIGRATIONS}.should_create_delta_for_adding_all_new_partitions",
    f"{MIGRATIONS}.partitioning_with_soft_deletes_multiple_migrations",
    "CoreTests.schema_migration_regressions.do_not_repeatedly_patch",
)
async def test_partitions_can_change(database: Database) -> None:
    async with database.store() as store:
        await save(store, *(Part(age=age, name=str(age)) for age in (5, 25, 45, 65)))
    await database.apply(AGES)
    assert database.partitions() == {"young": 1, "older": 3, "default": 0}
    [(oid,)] = database.execute("select 'mt_doc_part_young'::regclass::oid")

    await database.apply(RangePartitions("age", {"young": (0, 20), "older": (20, 40)}))
    assert database.partitions() == {"young": 1, "older": 1, "default": 2}
    await database.apply(RangePartitions("age", {"young": (0, 20), "older": (20, 40), "old": (40, 50)}))
    assert database.partitions() == {"young": 1, "older": 1, "old": 1, "default": 1}
    await database.apply(RangePartitions("age", {"young": (0, 20)}))
    assert database.partitions() == {"young": 1, "default": 3}
    # What does not change is not copied.
    assert database.execute("select 'mt_doc_part_young'::regclass::oid") == [(oid,)]

    await database.apply(HashPartitions("age", ["one"]), indexes=[Index("name")])
    assert database.partitions() == {"one": 4}
    await database.apply(Metadata.DELETED, soft_deleted=True, indexes=[Index("name")])
    assert database.partitions() == {"default": 4, "deleted": 0}
    async with database.store(Metadata.DELETED, soft_deleted=True, indexes=[Index("name")]) as store:
        assert await names(store) == ["25", "45", "5", "65"]


async def test_a_migration_can_be_undone(database: Database) -> None:
    async with database.store() as store:
        await save(store, *(Part(age=age) for age in (5, 25)))
    before = database.store()
    migration = await database.store(AGES).storage.apply_all_configured_changes_to_database()
    with pytest.raises(SchemaMismatchError, match="partitioned by RANGE"):
        await before.storage.create_migration()
    database.execute(migration.rollback_sql)
    await before.storage.assert_database_matches_configuration()
    assert database.execute("select count(*) from mt_doc_part") == [(2,)]


async def test_partitions_are_not_removed_by_a_store_without_them(database: Database) -> None:
    await database.apply(AGES)
    with pytest.raises(SchemaMismatchError, match=r"partitioned by RANGE \(age\); use `partition_by`"):
        await database.apply()


async def test_a_store_that_changes_nothing_checks_the_partitions(database: Database) -> None:
    await database.apply(AGES)
    for partition_by in (None, HashPartitions("name", ["one"])):
        store = DocumentStore(database.conninfo, StoreOptions(schema=database.schema, auto_create=AutoCreate.NONE))
        store.documents.register(Part, partition_by=partition_by, duplicated=["age", "name"])
        async with store:
            with pytest.raises(SchemaMismatchError):
                await names(store)


@pytest.mark.baseline(
    f"{CONFIGURATION}.configure_list_partitioning_with_external_managed_partitioins_on_tenant_id",
    f"{CONFIGURATION}.configure_range_partitioning_with_external_managed_partitions_on_tenant_id",
    "CoreTests.Bug_4779_partition_document_by_date.externally_managed_range_partitioning_by_date",
)
async def test_others_can_manage_the_partitions(database: Database) -> None:
    await database.apply(RangePartitions("made"))
    assert database.partitions() == {"default": 0}
    database.execute("create table july partition of mt_doc_part for values from ('2026-07-01') to ('2026-08-01')")
    async with database.store(RangePartitions("made")) as store:
        await save(store, Part())
    await database.apply(RangePartitions("made"))
    assert database.partitions() == {"default": 0, "july": 1}


def rolling(month: int, period: Period = Period.MONTH) -> RollingPartitions:
    return RollingPartitions("made", period, ahead=1, behind=2, now=lambda: datetime(2026, month, 15, 12, tzinfo=UTC))


JULY = ["default", "m202605", "m202606", "m202607", "m202608"]


@pytest.mark.baseline(
    f"{ROLLING}.the_table_keeps_marten_managed_partition_reconciliation",
    f"{ROLLING}.the_declared_window_is_the_policy_window",
    f"{ROLLING}.creates_the_whole_window_plus_a_default_overflow_partition",
    f"{ROLLING}.re_applying_an_unmoved_window_is_a_no_op",
    f"{ROLLING}.rolling_the_window_forward_is_additive_and_never_a_rebuild",
    f"{ROLLING}.drops_partitions_that_have_aged_past_the_retention_floor",
    f"{ROLLING}.the_host_startup_pass_rolls_the_window_forward_and_retires_the_aged_partitions",
    f"{ROLLING}.rows_outside_the_provisioned_window_land_in_the_default_partition",
    "CoreTests.Bug_4779_partition_document_by_date.marten_managed_monthly_range_partitioning_is_idempotent",
)
async def test_partitions_roll_forward(database: Database) -> None:
    def at(month: int) -> datetime:
        return datetime(2026, month, 10, tzinfo=UTC)

    await database.apply(rolling(7))
    assert list(database.partitions()) == JULY
    async with database.store(rolling(7)) as store:
        await save(store, Part(made=at(1)), Part(made=at(5)), Part(made=at(7)), Part(made=at(10)))
    assert database.partitions()["default"] == 2

    await database.apply(rolling(9))
    expected = {"default": 1, "m202605": 1, "m202606": 0, "m202607": 1, "m202608": 0, "m202609": 0, "m202610": 1}
    assert database.partitions() == expected
    database.execute("create table other partition of mt_doc_part for values from ('2020-01-01') to ('2020-02-01')")

    later = database.store(rolling(10))
    assert await later.storage.drop_aged_partitions() == [f"mt_doc_part_m20260{month}" for month in (5, 6, 7)]
    assert "m202611" not in database.partitions()
    await later.storage.roll_partitions_forward()
    assert list(database.partitions()) == ["default", *(f"m2026{m}" for m in ("08", "09", "10", "11")), "other"]
    assert await database.store(rolling(12)).storage.apply_rolling_partitions() == [
        "mt_doc_part_m202608",
        "mt_doc_part_m202609",
    ]
    assert "m202701" in database.partitions()


@pytest.mark.baseline(f"{ROLLING}.the_apply_pass_is_idempotent_and_safe_to_run_concurrently")
async def test_many_can_roll_at_once(database: Database) -> None:
    await asyncio.gather(*(database.store(rolling(7)).storage.apply_rolling_partitions() for _ in range(4)))
    assert list(database.partitions()) == JULY


@pytest.mark.parametrize(
    ("period", "names"),
    [
        (Period.HOUR, ["h2026010122", "h2026010123", "h2026010200", "h2026010201"]),
        (Period.DAY, ["d20251231", "d20260101", "d20260102", "d20260103"]),
        (Period.WEEK, ["w20251215", "w20251222", "w20251229", "w20260105"]),
        (Period.MONTH, ["m202511", "m202512", "m202601", "m202602"]),
        (Period.YEAR, ["y2024", "y2025", "y2026", "y2027"]),
    ],
)
def test_periods(period: Period, names: list[str]) -> None:
    now = datetime.fromisoformat("2026-01-02T02:30:00+02:00")
    partitions = RollingPartitions("made", period, ahead=1, behind=2, now=lambda: now)
    bounds = partitions.bounds(str)
    assert list(bounds) == [*names, "default"]
    starts = [period.start_in(name) for name in names]
    assert starts[0] == partitions.oldest
    assert None not in starts
    assert f"({starts[1]})" in bounds[names[0]]
    for wrong in ("x", "default", names[0][1:], f"{names[0]}0", "w20260101", "m2026-1", "m20261"):
        assert period.start_in(wrong) is None


class Moment(BaseModel):
    id: UUID
    day: date


@pytest.mark.baseline(f"{ROLLING}.refuses_a_partition_key_that_is_not_a_point_in_time")
@pytest.mark.parametrize(
    ("partition_by", "message"),
    [
        (lambda: RollingPartitions("age", Period.DAY, 1, 1), "needs to be a time"),
        (lambda: RollingPartitions("made", Period.DAY, -1, 1), "negative number"),
        (lambda: HashPartitions("note", ["one"]), "cannot be None"),
        (lambda: HashPartitions("nothing", ["one"]), "has no field 'nothing'"),
        (lambda: HashPartitions(Metadata.TENANT_ID, ["one"]), "has no TENANT_ID"),
        (lambda: Metadata.DELETED, "has no DELETED"),
        (lambda: HashPartitions(Metadata.HEADERS, ["one"]), "HEADERS cannot decide"),
        (lambda: HashPartitions("name", ["one", "ONE"]), "different names"),
        (lambda: HashPartitions("name", ["default"]), "different names"),
        (lambda: ListPartitions("name", {'"; drop table x': "a"}), "cannot be the name"),
    ],
)
def test_what_is_refused(database: Database, partition_by: Callable[[], Any], message: str) -> None:
    with pytest.raises(ConfigurationError, match=message):
        database.store(partition_by())


async def test_more_that_is_refused(database: Database) -> None:
    with pytest.raises(ConfigurationError, match=r"must be Metadata\.TENANT_ID"):
        StoreOptions(partition_tenants=HashPartitions("name", ["a"]))
    with pytest.raises(ConfigurationError, match="too long"):
        await database.apply(HashPartitions("name", ["a" * 60]))
    naive = RangePartitions("made", {"a": (datetime(2026, 1, 1), datetime(2026, 2, 1))})  # noqa: DTZ001
    with pytest.raises(ConfigurationError, match="time zone"):
        await database.apply(naive)
    overlapping = RangePartitions("age", {"a": (0, 5), "b": (3, 9)})
    with pytest.raises((SchemaMigrationError, psycopg.Error), match="overlap"):
        await database.apply(overlapping)


async def test_dates_can_roll(database: Database) -> None:
    store = DocumentStore(
        database.conninfo, StoreOptions(schema=database.schema, auto_create=AutoCreate.CREATE_OR_UPDATE)
    )
    now = datetime(2026, 7, 1, tzinfo=UTC)
    store.documents.register(Moment, partition_by=RollingPartitions("day", Period.MONTH, 0, 0, lambda: now))
    async with store:
        await save(store, Moment(id=uuid4(), day=date(2026, 7, 31)))
    assert database.partitions("mt_doc_moment") == {"default": 0, "m202607": 1}
