"""Updating the schema of a store whose configuration has changed."""

import asyncio
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
import sqlalchemy as sa
from psycopg import sql
from pydantic import BaseModel, Field, RootModel

from pymarten import (
    AutoCreate,
    Concurrency,
    DocumentStore,
    FlatTableProjection,
    Index,
    Migration,
    NewEvent,
    ProjectionLifecycle,
    SchemaMigrationError,
    SchemaMismatchError,
    SnapshotLifecycle,
    StoreOptions,
    StreamIdentity,
    TagQuery,
    TagStorage,
    TenancyStyle,
    fields,
)
from tests.database import MartenDatabases

LATER = "EventSourcingTests.dcb_tag_storage_regressions"
INDEXES = "EventSourcingTests.ignoring_indexes_on_event_store_tables"
SCHEMA = "EventSourcingTests.event_schema_regressions"


class Product(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = ""
    price: Decimal = Decimal(0)
    version: int = 0


class Numbered(BaseModel):
    id: int = 0


class Customer(RootModel[UUID], frozen=True):
    pass


class Paid(BaseModel):
    amount: Decimal


class Balance(BaseModel):
    id: UUID
    total: Decimal = Decimal(0)

    @classmethod
    def create(cls, event: Paid) -> Balance:
        return cls(id=UUID(int=0), total=event.amount)


class Database:
    """One schema, used by stores with different configurations."""

    def __init__(self, conninfo: str) -> None:
        self.conninfo = conninfo
        self.schema = f"migrations_{uuid4().hex}"

    def store(self, auto_create: AutoCreate = AutoCreate.CREATE_OR_UPDATE, **options: Any) -> DocumentStore:  # noqa: ANN401
        return DocumentStore(self.conninfo, StoreOptions(schema=self.schema, auto_create=auto_create, **options))

    def products(
        self,
        auto_create: AutoCreate = AutoCreate.CREATE_OR_UPDATE,
        *,
        event_metadata: bool = False,
        **settings: Any,  # noqa: ANN401
    ) -> DocumentStore:
        store = self.store(auto_create, event_metadata=event_metadata)
        store.documents.register(Product, **settings)
        return store

    def execute(self, query: str) -> list[Any]:
        """Run SQL in the schema."""
        with psycopg.connect(self.conninfo) as connection:
            connection.execute(sql.SQL("set search_path to {}").format(sql.Identifier(self.schema)))
            cursor = connection.execute(query.encode())
            return cursor.fetchall() if cursor.description else []

    def indexes(self) -> set[str]:
        return {
            name for (name,) in self.execute("select indexname from pg_indexes where schemaname = current_schema()")
        }

    def columns(self, table: str) -> dict[str, str]:
        return dict(
            self.execute(
                "select column_name, data_type from information_schema.columns"
                f" where table_schema = current_schema() and table_name = '{table}'"
            )
        )


@pytest.fixture
def database(marten_databases: MartenDatabases) -> Database:
    return Database(marten_databases.empty())


async def store_product(store: DocumentStore, **values: Any) -> Product:  # noqa: ANN401
    product = Product(**values)
    async with store.lightweight_session() as session:
        session.store(product)
        await session.save_changes()
    return product


async def test_a_table_is_updated_when_it_is_first_used(database: Database) -> None:
    async with database.products() as store:
        tea = await store_product(store, name="tea", price=Decimal("2.50"))
    async with database.products(duplicated=["price"], indexes=[Index("name")], soft_deleted=True) as store:
        p = fields(Product)
        async with store.lightweight_session() as session:
            assert await session.query(Product).where(p.price == Decimal("2.50")).to_list() == [tea]
            session.delete(tea)
            await session.save_changes()
            assert not await session.query(Product).exists()
        assert database.execute("select price, mt_deleted from mt_doc_product") == [(Decimal("2.50"), True)]
        assert not await store.storage.create_migration()


@pytest.mark.baseline(
    "CoreTests.apply_all_changes_with_auto_create_override.a_create_or_update_override_migrates_a_create_only_store"
)
async def test_an_override_can_allow_more(database: Database) -> None:
    await database.products().storage.apply_all_configured_changes_to_database()
    storage = database.products(AutoCreate.CREATE_ONLY, duplicated=["name"]).storage
    await storage.apply_all_configured_changes_to_database(AutoCreate.CREATE_OR_UPDATE)
    await storage.assert_database_matches_configuration()


@pytest.mark.baseline(
    "CoreTests.apply_all_changes_with_auto_create_override"
    ".a_create_only_override_is_not_overruled_by_a_create_or_update_store"
)
async def test_an_override_can_allow_less(database: Database) -> None:
    await database.products().storage.apply_all_configured_changes_to_database()
    storage = database.products(duplicated=["name"]).storage
    with pytest.raises(SchemaMigrationError, match=r"does not allow these changes:\nalter table .* add column name"):
        await storage.apply_all_configured_changes_to_database(AutoCreate.CREATE_ONLY)
    with pytest.raises(SchemaMismatchError, match=r"needs these changes:\nalter table .* add column name"):
        await storage.assert_database_matches_configuration()


async def test_create_only_creates_what_is_missing_and_changes_nothing(database: Database) -> None:
    async with database.products() as store:
        await store_product(store)
    async with database.products(AutoCreate.CREATE_ONLY, indexes=[Index("name")]) as store:
        await store_product(store)
        async with store.lightweight_session() as session:
            session.store(Numbered())
            await session.save_changes()
        assert "mt_doc_product_idx_name" not in database.indexes()
    async with database.products(AutoCreate.CREATE_ONLY, duplicated=["name"]) as store:
        with pytest.raises(SchemaMismatchError, match="it has no column name"):
            await store_product(store)


async def test_none_changes_nothing_by_itself_but_can_be_told_to(database: Database) -> None:
    async with database.products(AutoCreate.NONE) as store:
        with pytest.raises(SchemaMismatchError, match="has no table mt_doc_product"):
            await store_product(store)
        # The open store notices that the database has changed.
        await store.storage.apply_all_configured_changes_to_database()
        await store_product(store)


async def test_the_event_store_is_updated(database: Database) -> None:
    stream = uuid4()
    async with database.store() as store, store.lightweight_session() as session:
        session.events.start_stream(stream, Paid(amount=Decimal(1)))
        await session.save_changes()

    # Without permission to change it, the store does not even open.
    with pytest.raises(SchemaMismatchError, match="it does not record the causation_id, correlation_id"):
        async with database.store(AutoCreate.NONE, event_metadata=True):
            pass
    async with database.store(event_metadata=True) as store, store.lightweight_session() as session:
        session.metadata.correlation_id = "abc"
        session.events.append(stream, Paid(amount=Decimal(2)))
        await session.save_changes()
        events = await session.events.fetch_stream(stream)
        assert [event.correlation_id for event in events] == [None, "abc"]


async def test_an_open_store_notices_changes_to_the_event_store(database: Database) -> None:
    store = database.store(AutoCreate.NONE)
    store.projections.snapshot(Balance, SnapshotLifecycle.INLINE)
    async with store:
        done = await store.storage.apply_all_configured_changes_to_database()
        assert done.creates_only
        async with store.lightweight_session() as session:
            stream = uuid4()
            session.events.start_stream(stream, Paid(amount=Decimal(3)))
            await session.save_changes()
            assert await session.load(Balance, stream) is not None


async def test_nothing_is_dropped_that_is_not_known(database: Database) -> None:
    async with database.products(indexes=[Index("name")]) as store:
        await store_product(store)
    database.execute(
        "create index by_hand on mt_doc_product (mt_last_modified); create index other on mt_doc_product (id);"
        " alter table mt_doc_product add constraint has_data check (data is not null);"
        " create table mine (id int); create function mine() returns int language sql as 'select 1'"
    )
    await database.products(ignored_indexes=["by_hand"]).storage.apply_all_configured_changes_to_database()
    # An index that nobody vouches for goes, as in .NET.
    assert database.indexes() == {"pkey_mt_doc_product_id", "by_hand"}
    assert database.execute("select mine() from pg_constraint where conname = 'has_data'") == [(1,)]
    assert database.columns("mine") == {"id": "integer"}


@pytest.mark.baseline(
    f"{INDEXES}.ignored_index_is_propagated_to_events_table",
    f"{INDEXES}.ignored_index_is_propagated_to_streams_table",
    f"{INDEXES}.ignored_index_is_propagated_to_event_progression_table",
    f"{INDEXES}.ignore_index_through_configuration",
)
async def test_ignored_event_indexes_stay(database: Database) -> None:
    async def update(**options: Any) -> set[str]:  # noqa: ANN401
        store = database.store(**options)
        store.events.register(Paid)
        await store.storage.apply_all_configured_changes_to_database()
        return database.indexes()

    before = await update()
    ours = {"by_type", "by_age", "by_progress"}
    database.execute(
        "create index by_type on mt_events (type); create index by_age on mt_streams (created);"
        " create index by_progress on mt_event_progression (last_seq_id)"
    )
    assert await update(ignored_event_indexes=frozenset(ours)) == before | ours
    assert await update() == before


@pytest.mark.baseline(
    f"{LATER}.the_tag_index_can_be_left_to_the_operator",
    f"{LATER}.an_operator_built_index_is_left_alone_by_a_later_migration",
)
@pytest.mark.parametrize("exists", [False, True])
async def test_a_tag_index_can_be_built_later(database: Database, *, exists: bool) -> None:
    index = "idx_mt_events_tags"

    def store(**options: Any) -> DocumentStore:  # noqa: ANN401
        store = database.store(**options)
        store.events.register(Paid)
        return store

    if exists:
        await store().storage.apply_all_configured_changes_to_database()
    tagged = store(tag_storage=TagStorage.HSTORE, ignored_event_indexes=frozenset({index}))
    tagged.events.register_tag(Customer, "customer")
    await tagged.storage.apply_all_configured_changes_to_database()
    assert "tags" in database.columns("mt_events")
    assert index not in database.indexes()
    database.execute(f"create index {index} on mt_events using gin (tags)")
    assert not await tagged.storage.apply_all_configured_changes_to_database()
    await tagged.storage.assert_database_matches_configuration()
    assert index in database.indexes()


@pytest.mark.baseline(
    f"{LATER}.tag_tables_migrate_to_archived_partitioning_and_keep_their_events",
    f"{SCHEMA}.can_create_schema_with_long_tag_type_name",
    f"{SCHEMA}.can_create_schema_with_long_tag_type_name_without_archived_partitioning",
)
@pytest.mark.parametrize("tenant", [None, "acme"])
@pytest.mark.parametrize("suffix", ["customer", "customer_with_a_name_that_leaves_little_room"])
async def test_tag_tables_get_partitions(database: Database, tenant: str | None, suffix: str) -> None:
    def store(*, partitioned: bool) -> DocumentStore:
        tenancy = TenancyStyle.CONJOINED if tenant else TenancyStyle.SINGLE
        store = database.store(tenancy=tenancy, partition_archived_streams=partitioned)
        store.events.register(Paid)
        store.events.register_tag(Customer, suffix)
        return store

    async def amounts(store: DocumentStore, customer: Customer) -> list[int]:
        async with store.query_session(tenant=tenant) as session:
            return [int(event.data.amount) for event in await session.events.query_by_tags(TagQuery(customer))]

    def paid(amount: int, customer: Customer) -> NewEvent[Paid]:
        return NewEvent(Paid(amount=Decimal(amount)), tags=[customer])

    one, other = Customer(uuid4()), Customer(uuid4())
    async with store(partitioned=False) as old, old.lightweight_session(tenant=tenant) as session:
        streams = [session.events.start_stream(None, paid(n, other if n == 3 else one)) for n in range(1, 5)]
        await session.save_changes()
        session.events.archive_stream(streams[3])
        await session.save_changes()
    new = store(partitioned=True)
    await new.storage.apply_all_configured_changes_to_database()
    await new.storage.assert_database_matches_configuration()
    count = (
        f"select tableoid::regclass::text like '%archived', count(*) from mt_event_tag_{suffix} group by 1 order by 1"
    )
    if suffix == "customer":
        assert database.execute(count) == [(False, 3), (True, 1)]
    async with new:
        assert (await amounts(new, one), await amounts(new, other)) == ([1, 2], [3])
        async with new.lightweight_session(tenant=tenant) as session:
            session.events.archive_stream(streams[1])
            session.events.unarchive_stream(streams[3])
            session.events.start_stream(None, paid(5, one))
            await session.save_changes()
        assert await amounts(new, one) == [1, 4, 5]


async def test_a_broken_index_is_built_again(database: Database) -> None:
    storage = database.products(indexes=[Index("name")]).storage
    await storage.apply_all_configured_changes_to_database()
    index = "indexrelid = 'mt_doc_product_idx_name'::regclass"
    database.execute(f"update pg_index set indisvalid = false where {index}")
    assert await storage.apply_all_configured_changes_to_database()
    assert database.execute(f"select indisvalid from pg_index where {index}") == [(True,)]


async def test_a_failing_change_leaves_everything_as_it_was(database: Database) -> None:
    async with database.products() as store:
        await store_product(store, name="tea")
        await store_product(store, name="tea")
    storage = database.products(duplicated=["price"], indexes=[Index("name", unique=True)]).storage
    with pytest.raises(SchemaMigrationError, match="is unchanged: could not create unique index"):
        await storage.apply_all_configured_changes_to_database()
    assert "price" not in database.columns("mt_doc_product")


async def test_what_cannot_be_changed(database: Database) -> None:
    class Text(BaseModel):
        id: str

    def with_ids(model: type[BaseModel], auto_create: AutoCreate) -> DocumentStore:
        store = database.store(auto_create)
        store.documents.register(model, alias="thing")
        store.documents.register(Product)
        return store

    async with with_ids(Numbered, AutoCreate.CREATE_OR_UPDATE) as store, store.lightweight_session() as session:
        session.store(Numbered(), Product())
        await session.save_changes()

    class Guid(BaseModel):
        id: UUID

    store = with_ids(Guid, AutoCreate.CREATE_OR_UPDATE)
    reason = "mt_doc_thing: id cannot change from integer to uuid"
    with pytest.raises(SchemaMigrationError, match=reason):
        await store.storage.apply_all_configured_changes_to_database()
    with pytest.raises(SchemaMismatchError, match=reason):
        await store.storage.assert_database_matches_configuration()
    with pytest.raises(SchemaMigrationError, match=reason):
        await store.storage.write_migration_file("unused.sql")

    # Ids that can be converted are.
    await with_ids(Text, AutoCreate.CREATE_OR_UPDATE).storage.apply_all_configured_changes_to_database()
    assert database.execute("select id from mt_doc_thing") == [("1",)]
    with pytest.raises(SchemaMigrationError, match="invalid input syntax for type uuid"):
        await store.storage.apply_all_configured_changes_to_database(AutoCreate.ALL)
    await with_ids(Numbered, AutoCreate.ALL).storage.apply_all_configured_changes_to_database()
    assert database.execute("select id from mt_doc_thing") == [(1,)]

    # This replaces the table, but no other.
    await store.storage.apply_all_configured_changes_to_database(AutoCreate.ALL)
    assert database.columns("mt_doc_thing")["id"] == "uuid"
    counts = "select (select count(*) from mt_doc_thing), (select count(*) from mt_doc_product)"
    assert database.execute(counts) == [(0, 1)]


@pytest.mark.parametrize("auto_create", [AutoCreate.CREATE_OR_UPDATE, AutoCreate.ALL])
async def test_features_of_dotnet_are_not_destroyed(database: Database, auto_create: AutoCreate) -> None:
    storage = database.products(auto_create, indexes=[Index("name")]).storage
    await database.products().storage.apply_all_configured_changes_to_database()
    database.execute("alter table mt_doc_product add column mt_doc_type varchar default 'BASE'")
    with pytest.raises(SchemaMismatchError, match="mt_doc_product holds documents of several classes"):
        await storage.apply_all_configured_changes_to_database()
    database.execute("drop table mt_doc_product; create table mt_doc_product (id uuid) partition by hash (id)")
    with pytest.raises(SchemaMismatchError, match="mt_doc_product is partitioned"):
        await storage.apply_all_configured_changes_to_database()


async def test_an_event_store_with_unknown_features_is_left_alone(database: Database) -> None:
    async with database.store() as store, store.lightweight_session() as session:
        session.events.start_stream(uuid4(), Paid(amount=Decimal(1)))
        await session.save_changes()

    store = database.store(AutoCreate.ALL, stream_identity=StreamIdentity.STRING)
    store.events.register(Paid)
    with pytest.raises(SchemaMismatchError, match="stream ids are GUID, not STRING"):
        await store.storage.apply_all_configured_changes_to_database()
    async with store, store.lightweight_session() as session:
        session.events.start_stream("a", Paid(amount=Decimal(1)))
        with pytest.raises(SchemaMismatchError, match="stream ids are GUID, not STRING"):
            await session.save_changes()

    [(definition,)] = database.execute("select pg_get_functiondef('mt_quick_append_events'::regproc)")
    database.execute("drop function mt_quick_append_events")
    database.execute(definition.replace("bdatas bytea[]", "bdatas bytea[], tag_values text[]"))
    store = database.store()
    store.events.register(Paid)
    with pytest.raises(SchemaMismatchError, match="needs unsupported features: tag_values"):
        await store.storage.create_migration()


async def test_tenants_can_be_introduced_later(database: Database) -> None:
    stream = uuid4()
    async with database.store() as store, store.lightweight_session() as session:
        session.events.start_stream(stream, Paid(amount=Decimal(1)))
        session.store(tea := Product(name="tea"))
        await session.save_changes()
    async with database.store(tenancy=TenancyStyle.CONJOINED) as store:
        async with store.lightweight_session(tenant="acme") as session:
            assert await session.load(Product, tea.id) is None
            assert await session.events.fetch_stream(stream) == []
            session.events.start_stream(stream, Paid(amount=Decimal(2)))
            session.store(tea)
            await session.save_changes()
        async with store.query_session(tenant="*DEFAULT*") as query:
            assert await query.load(Product, tea.id) == tea
            assert len(await query.events.fetch_stream(stream)) == 1


async def test_versions_start_afresh_when_their_kind_changes(database: Database) -> None:
    async with database.products() as store:
        tea = await store_product(store, name="tea")
    for concurrency, kind in [
        (Concurrency.REVISIONS, "integer"),
        (Concurrency.NONE, "uuid"),
        (Concurrency.REVISIONS, "integer"),
    ]:
        async with database.products(concurrency=concurrency) as store, store.query_session() as session:
            loaded = await session.load(Product, tea.id)
            assert loaded is not None
            assert loaded.name == "tea"
            assert database.columns("mt_doc_product")["mt_version"] == kind


async def test_a_wider_version_stays(database: Database) -> None:
    storage = database.products(concurrency=Concurrency.REVISIONS).storage
    await storage.apply_all_configured_changes_to_database()
    database.execute("alter table mt_doc_product alter column mt_version type bigint")
    assert not await storage.create_migration()


async def test_an_index_on_a_column_that_is_made_again(database: Database) -> None:
    class Priced(BaseModel):
        id: UUID = Field(default_factory=uuid4)
        price: int = 7

    async with database.store() as store:
        store.documents.register(Priced, alias="product", duplicated=["price"])
        async with store.lightweight_session() as session:
            session.store(Priced())
            await session.save_changes()
    before = database.indexes()
    await database.products(duplicated=["price"]).storage.apply_all_configured_changes_to_database()
    assert database.columns("mt_doc_product")["price"] == "numeric"
    assert database.execute("select price from mt_doc_product") == [(Decimal(7),)]
    assert database.indexes() == before


def ledger(*columns: sa.Column[Any] | sa.Index, **options: Any) -> Callable[[], FlatTableProjection]:  # noqa: ANN401
    class Ledger(FlatTableProjection):
        table = sa.Table("ledger", sa.MetaData(), sa.Column("id", sa.Uuid, primary_key=True), *columns, **options)

        def __init__(self) -> None:
            super().__init__()
            row = self.project(Paid).map("amount")
            for name in set(self.table.columns.keys()) - {"id", "amount"}:
                row.set(name, "text")

    return Ledger


async def test_flat_tables_are_updated(database: Database) -> None:
    async def use(projection: Callable[[], FlatTableProjection], auto_create: AutoCreate) -> None:
        store = database.store(auto_create)
        store.projections.add(projection(), ProjectionLifecycle.INLINE)
        async with store, store.lightweight_session() as session:
            session.events.start_stream(uuid4(), Paid(amount=Decimal(1)))
            await session.save_changes()

    update = AutoCreate.CREATE_OR_UPDATE
    await use(ledger(sa.Column("amount", sa.Integer), sa.Column("old", sa.Text)), update)
    note = sa.Column("note", sa.String(10), server_default="none", nullable=False)
    await use(ledger(sa.Column("amount", sa.Numeric), note, sa.Index("by_amount", "amount")), update)
    assert database.columns("ledger") == {"id": "uuid", "amount": "numeric", "note": "character varying"}
    assert database.execute("select amount, note from ledger") == [(Decimal(1), "none"), (Decimal(1), "text")]
    assert "by_amount" in database.indexes()

    # A longer value is not cut off.
    note = sa.Column("note", sa.String(3), server_default="-", nullable=False)
    with pytest.raises(SchemaMigrationError, match="value too long"):
        await use(ledger(sa.Column("amount", sa.Numeric), note), update)

    required = ledger(sa.Column("amount", sa.Numeric), sa.Column("why", sa.Text, nullable=False))
    with pytest.raises(SchemaMigrationError, match="ledger: existing rows have no value for the new column why"):
        await use(required, update)
    await use(required, AutoCreate.ALL)
    assert database.execute("select amount, why from ledger") == [(Decimal(1), "text")]


async def test_a_flat_table_in_another_schema(database: Database) -> None:
    other = f"{database.schema}_Reports"

    def store(*columns: sa.Column[Any]) -> DocumentStore:
        store = database.store()
        store.projections.add(ledger(*columns, schema=other)(), ProjectionLifecycle.INLINE)
        return store

    await store(sa.Column("amount", sa.Integer)).storage.apply_all_configured_changes_to_database()
    changed = store(sa.Column("amount", sa.Numeric)).storage
    migration = await changed.apply_all_configured_changes_to_database()
    assert migration.updates == (
        f'alter table "{other}".ledger alter column amount type numeric using amount::numeric',
    )
    await changed.assert_database_matches_configuration()


def everything(database: Database) -> DocumentStore:
    store = database.store(tenancy=TenancyStyle.CONJOINED, event_metadata=True)
    store.documents.register(
        Product,
        concurrency=Concurrency.REVISIONS,
        duplicated=["price"],
        indexes=[Index("name", unique=True)],
        soft_deleted=True,
    )
    store.documents.register(Numbered)
    store.projections.snapshot(Balance, SnapshotLifecycle.ASYNC)
    store.projections.add(ledger(sa.Column("amount", sa.Numeric))(), ProjectionLifecycle.ASYNC)
    return store


async def test_migration_files(database: Database, tmp_path: Path) -> None:
    old = database.products(duplicated=["name"], metadata=True)
    old.events.register(Paid)
    await old.storage.apply_all_configured_changes_to_database()
    async with old:
        await store_product(old, name="tea", price=Decimal(3))

    storage = everything(database).storage
    path = tmp_path / "2.tenants.sql"
    await storage.write_migration_file(path)
    database.execute(path.read_text(encoding="utf-8"))
    await storage.assert_database_matches_configuration()
    assert database.execute("select tenant_id, price, mt_version from mt_doc_product") == [("*DEFAULT*", 3, 0)]

    database.execute((tmp_path / "2.tenants.drop.sql").read_text(encoding="utf-8"))
    await old.storage.assert_database_matches_configuration()
    for table in ("mt_hilo", "mt_doc_balance", "ledger"):
        assert database.columns(table) == {}


async def test_the_whole_script(database: Database) -> None:
    storage = everything(database).storage
    script = await storage.to_database_script()
    # It does not depend on what is there.
    database.execute(script)
    assert re_created(await storage.to_database_script()) == re_created(script)
    assert await storage.create_migration() == Migration()


def re_created(script: str) -> str:
    """Without the one default that contains the current time."""
    return "\n".join(line for line in script.splitlines() if "create table" not in line or "mt_events" not in line)


async def test_a_store_of_documents_gets_no_event_store(database: Database) -> None:
    await database.products().storage.apply_all_configured_changes_to_database()
    assert database.columns("mt_doc_product")
    assert database.columns("mt_events") == {}


async def test_many_processes_can_start_at_once(database: Database) -> None:
    async with database.products() as store:
        await store_product(store, price=Decimal(5))

    async def start() -> None:
        async with database.products(duplicated=["price"], indexes=[Index("name")]) as store:
            await store_product(store, price=Decimal(5))

    await asyncio.gather(*(start() for _ in range(6)))
    assert database.execute("select price from mt_doc_product") == [(Decimal(5),)] * 7


async def test_a_user_who_may_not_create_temporary_tables(marten_databases: MartenDatabases) -> None:
    conninfo = marten_databases.new(StoreOptions())
    role = f"reader_{uuid4().hex}"
    with psycopg.connect(conninfo) as connection:
        name = sql.Identifier(connection.info.dbname)
        connection.execute(sql.SQL("revoke temporary on database {} from public").format(name))
        connection.execute(sql.SQL("create role {} login password 'x'").format(sql.Identifier(role)))
    store = DocumentStore(psycopg.conninfo.make_conninfo(conninfo, user=role, password="x"))  # noqa: S106
    store.documents.register(Product)
    with pytest.raises(SchemaMigrationError, match="needs the right to create temporary tables"):
        await store.storage.create_migration()


async def test_long_names(database: Database) -> None:
    # 67 characters for the name of the primary key. .NET gives it the same one.
    alias = "a" * 52
    storage = database.products(alias=alias).storage
    await storage.apply_all_configured_changes_to_database()
    [name] = database.indexes()
    assert len(name) == 63
    assert name.startswith(f"pkey_mt_doc_{'a' * 46}_")
    assert not await storage.create_migration()


async def test_events_are_never_dropped(database: Database) -> None:
    async with database.store() as store, store.lightweight_session() as session:
        session.events.start_stream(uuid4(), Paid(amount=Decimal(1)))
        await session.save_changes()
    database.execute("alter table mt_events drop column id")
    store = database.store(AutoCreate.ALL)
    store.events.register(Paid)
    with pytest.raises(SchemaMigrationError, match="mt_events: existing rows have no value for the new column id"):
        await store.storage.apply_all_configured_changes_to_database()
    assert database.execute("select count(*) from mt_events") == [(1,)]


async def test_an_open_store_uses_what_an_update_adds(database: Database) -> None:
    old = database.products(event_metadata=True)
    old.events.register(Paid)
    await old.storage.apply_all_configured_changes_to_database()

    async with database.products(AutoCreate.NONE, metadata=True) as store:
        product = await store_product(store)
        async with store.lightweight_session() as session:
            session.events.start_stream(uuid4(), Paid(amount=Decimal(1)))
            await session.save_changes()
            await store.storage.apply_all_configured_changes_to_database()

            session.metadata.correlation_id = "abc"
            session.store(product)
            session.events.start_stream(uuid4(), Paid(amount=Decimal(1)))
            await session.save_changes()
    assert database.execute("select correlation_id from mt_doc_product") == [("abc",)]
    # The events are now stored as this store is configured, without metadata.
    assert database.execute("select correlation_id from mt_events") == [(None,), (None,)]


@pytest.mark.parametrize("explicit", [False, True])
async def test_updates_wait_for_each_other(database: Database, explicit: bool) -> None:
    async with (
        await psycopg.AsyncConnection.connect(database.conninfo) as other,
        database.products() as store,
        asyncio.TaskGroup() as group,
    ):
        await other.execute("select pg_advisory_xact_lock(4004)")  # As .NET does.
        storage = store.storage
        task = group.create_task(
            storage.apply_all_configured_changes_to_database() if explicit else store_product(store)
        )
        await asyncio.sleep(0.3)
        assert not task.done()
        assert database.columns("mt_doc_product") == {}
        await other.rollback()
    assert database.columns("mt_doc_product")


async def test_a_default_that_does_not_fit_the_new_type(database: Database) -> None:
    async def update(column: sa.Column[Any]) -> None:
        store = database.store()
        store.projections.add(ledger(column)(), ProjectionLifecycle.INLINE)
        await store.storage.apply_all_configured_changes_to_database()

    await update(sa.Column("amount", sa.Text, server_default="none"))
    database.execute(f"insert into ledger values ('{uuid4()}', '7')")
    await update(sa.Column("amount", sa.Integer, server_default="8"))
    database.execute(f"insert into ledger values ('{uuid4()}')")
    assert database.execute("select amount from ledger order by amount") == [(7,), (8,)]

    database.execute("update ledger set amount = 1234 where amount = 8")
    with pytest.raises(SchemaMigrationError, match="value too long"):
        await update(sa.Column("amount", sa.String(3)))
